// Partie 6: GraphX analysis of the transfer graph (Scala / RDD API).
// Run after the export cell of notebooks/06_graphs.ipynb:
//   docker compose exec jupyter bash -c "spark-shell --master spark://spark-master:7077 --conf spark.cores.max=2 -i /workspace/graphx/graph_analysis.scala"

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

sc.setLogLevel("ERROR")
Seq("endpoint" -> "http://minio:9000", "access.key" -> "minioadmin",
    "secret.key" -> "minioadmin", "path.style.access" -> "true")
  .foreach { case (k, v) => sc.hadoopConfiguration.set(s"fs.s3a.$k", v) }
spark.conf.set("spark.sql.shuffle.partitions", "4")

val path = "s3a://lake/gold/graph_analysis/"
val vertices = spark.read.parquet(path + "vertices")
val edges = spark.read.parquet(path + "edges")

// 1. GraphX needs numeric ids: one unique Long per vertex, always in the same order
case class Node(id: String, kind: String, group: String)
val nodes: RDD[(VertexId, Node)] = vertices.select("id", "type", "hospital_group")
  .rdd.map(r => Node(r.getString(0), r.getString(1), r.getString(2)))
  .sortBy(_.id).zipWithIndex().map { case (n, i) => (i, n) }.cache()
val idOf = nodes.map { case (i, n) => (n.id, i) }.cache()
println(s"vertex ids: ${nodes.count()} | distinct: ${nodes.keys.distinct().count()}")

// 2. The whole graph: patients, facilities and departments
val allEdges: RDD[Edge[String]] = edges.select("src", "dst", "relationship").rdd
  .map(r => (r.getString(0), (r.getString(1), r.getString(2)))).join(idOf)
  .map { case (_, ((dst, rel), s)) => (dst, (s, rel)) }.join(idOf)
  .map { case (_, ((s, rel), d)) => Edge(s, d, rel) }
val fullGraph = Graph(nodes, allEdges).cache()
println(s"full graph: ${fullGraph.numVertices} vertices, ${fullGraph.numEdges} edges")

// 3. The weighted transfer graph: one edge per (from, to), weight = number of transfers
val facilityNodes = nodes.filter(_._2.kind == "facility").cache()
val weightedEdges: RDD[Edge[Long]] = fullGraph.edges
  .filter(_.attr == "TRANSFERRED_TO")
  .map(e => ((e.srcId, e.dstId), 1L)).reduceByKey(_ + _)
  .map { case ((s, d), w) => Edge(s, d, w) }.cache()
val network = Graph(facilityNodes, weightedEdges).cache()
println(s"transfer graph: ${network.numVertices} facilities, ${network.numEdges} links, " +
        s"${network.edges.map(_.attr).sum().toLong} transfers")

// Degrees weighted by the number of transfers
def weightedDegrees(g: Graph[Node, Long]): RDD[(VertexId, (Long, Long))] =
  g.aggregateMessages[(Long, Long)](
    t => { t.sendToDst((t.attr, 0L)); t.sendToSrc((0L, t.attr)) },
    (a, b) => (a._1 + b._1, a._2 + b._2))

// GraphX pageRank ignores edge attributes. Repeating each edge `weight` times gives the
// weighted result: a facility splits its rank in proportion to the transfers it sends.
def weightedPageRank(g: Graph[Node, Long]): RDD[(VertexId, Double)] =
  Graph(g.vertices, g.edges.flatMap(e => Iterator.fill(e.attr.toInt)(Edge(e.srcId, e.dstId, 1))))
    .pageRank(0.0001).vertices

type Row = (String, String, Long, Long, Double, Long)
def analyse(g: Graph[Node, Long]): RDD[(VertexId, Row)] = {
  val degrees = weightedDegrees(g)
  val ranks = weightedPageRank(g)
  val components = g.connectedComponents().vertices
  g.vertices.leftOuterJoin(degrees).join(ranks).join(components).map {
    case (i, (((n, d), rank), c)) =>
      val (in, out) = d.getOrElse((0L, 0L))
      (i, (n.id, n.group, in, out, rank, c))
  }
}

// 4. Time the weighted degrees, to compare with GraphFrames
network.edges.count()
val t0 = System.nanoTime()
weightedDegrees(network).count()
val degreeSeconds = (System.nanoTime() - t0) / 1e9
println(f"degrees: $degreeSeconds%.2f s")

// spark-shell hides errors raised while loading a script, so print them and exit with a code
try {
  // 5. Whole network, then each hospital group separately (only transfers inside the group)
  def table(rows: RDD[(VertexId, Row)], suffix: String) = rows
    .map { case (i, (id, g, in, out, r, c)) => (i, id, g, in, out, r, c) }
    .toDF("vertex_id", "id", "hospital_group", "in_" + suffix, "out_" + suffix,
          "pagerank_" + suffix, "component_" + suffix)

  val wholeNetwork = table(analyse(network), "network").withColumn("degree_seconds", lit(degreeSeconds))
  val groups = facilityNodes.map(_._2.group).distinct().collect().sorted
  val perGroup = groups.map { g =>
    val sub = network.subgraph(vpred = (_, n) => n.group == g)
    val result = analyse(sub).cache()
    val components = result.map(_._2._6).distinct().count()
    println(s"\n$g: ${sub.numVertices} facilities, ${sub.numEdges} links, " +
            s"${sub.edges.map(_.attr).sum().toLong} internal transfers, $components connected component(s)")
    println("  facility    in   out  pagerank")
    result.map(_._2).sortBy(-_._5).take(3).foreach { case (id, _, in, out, r, _) =>
      println(f"  $id%-8s $in%5d $out%5d  $r%8.3f") }
    table(result, "group")
  }.reduce(_ union _)

  // 6. Export, one folder per hospital group
  val metrics = perGroup.join(wholeNetwork.drop("vertex_id", "hospital_group"), "id").cache()
  metrics.write.mode("overwrite").partitionBy("hospital_group").parquet(path + "metrics_graphx")
  println(s"\nexported: ${metrics.count()} facilities to ${path}metrics_graphx")
  System.exit(0)
} catch {
  case e: Throwable => e.printStackTrace(); System.exit(1)
}
