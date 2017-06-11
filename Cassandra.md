#### Cassadra

Build distributed database clients with pre-built Cassandra stream stages.

[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraBind.png?raw=true" alt="CassandraBind" width="20%" height="20%" title="input a case class, output a BoundStatement">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraBind.scala)
[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraBoundQuery.png?raw=true" alt="CassandraBoundQuery" width="25%" height="25%" title="input a case class, output a ResultSet">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraBoundQuery.scala)
[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraConditional.png?raw=true" alt="CassandraConditional" width="25%" height="25%" title="input a BoundStatement for a Conditional operation, output an optional Row">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraConditional.scala)
[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraMappedPaging.png?raw=true" alt="CassandraMappedPaging" width="25%" height="25%" title="input a ResultSet, output a sequence of case classes it maps to">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraMappedPaging.scala)
[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraPaging.png?raw=true" alt="CassandraPaging" width="20%" height="20%" title="input a ResultSet, output a sequence of Row">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraPaging.scala)
[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraQuery.png?raw=true" alt="CassandraQuery" width="25%" height="25%" title="input a BoundStatement, output a ResultSet">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraQuery.scala)
[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraRetrySink.png?raw=true" alt="CassandraRetrySink" width="20%" height="20%" title="input a case class execute an operation on it, retry temporary errors with exponential backoff">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraRetrySink.scala)
[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraSink.png?raw=true" alt="CassandraSink" width="20%" height="20%" title="input a BoundStatement, execute it">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraSink.scala)

[Cassandra](https://academy.datastax.com/planet-cassandra/what-is-apache-cassandra) is one of the most popular distributed databases. *dendrites* generalizes many frequently used Cassandra operations, including backpressure to prevent overflow and local error handling with recovery. Pre-built Cassandra stream stages wrap Datastax’s Cassandra [Java Driver](http://docs.datastax.com/en/developer/java-driver//3.1/) and call it asynchronously.

###### Setup Cassandra client

Before running streams, the Cassandra cluster connection is configured with a [CassandraConfig](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/CassandraConfig.scala), initialized and managed with [provided functions](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/package.scala), and [PreparedStatements](http://docs.datastax.com/en/developer/java-driver//3.1/manual/statements/prepared/) are pre-parsed in the database.
```scala
createClusterSchemaSession(ShoppingCartConfig, 1)
CassandraShoppingCart.createTable(session, schema)
CassandraShoppingCartEvtLog.createTable(session, schema)
prepStmts = prepareStatements(session, schema)
```

###### Cassandra queries in a stream

![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraQueryStream.png?raw=true)

[CassandraBind](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraBind.scala) binds values to a PreparedStatement with a user defined function (UDF) to create a [BoundStatement](http://docs.datastax.com/en/drivers/java/3.1/com/datastax/driver/core/BoundStatement.html). Example insert, query bind [UDF](https://github.com/garyaiki/dendrites/blob/master/src/it/scala/com/github/garyaiki/dendrites/cassandra/Playlists.scala)

[CassandraQuery](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraQuery.scala) asynchronously executes BoundStatements. The Java driver returns a [ResultSetFuture](http://docs.datastax.com/en/drivers/java/3.1/com/datastax/driver/core/ResultSetFuture.html) (which extends Guava's [ListenableFuture](https://github.com/google/guava/wiki/ListenableFutureExplained)). This is mapped to a Scala Future. It's Success invokes an Akka [AsyncCallback](http://doc.akka.io/docs/akka/2.4/scala/stream/stream-customize.html#Using_asynchronous_side-channels) which pushes the [ResultSet](http://docs.datastax.com/en/drivers/java/3.1/com/datastax/driver/core/ResultSet.html).

[CassandraBoundQuery](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraBoundQuery.scala) binds and queries in a single stage.

[CassandraPaging](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraPaging.scala) pulls a ResultSet, having any number of [Rows](http://docs.datastax.com/en/drivers/java/3.1/com/datastax/driver/core/Row.html), and pushes a specified number of them.

[CassandraMappedPaging](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraMappedPaging.scala) pushes a specified number of user case classes instead of Rows.

An Akka Stream [built-in map stage](http://doc.akka.io/docs/akka/current/scala/stream/stages-overview.html#map) is created with a UDF that maps Rows to case classes. [ScalaCass](https://github.com/thurstonsand/scala-cass) helps do the mapping ([example](https://github.com/garyaiki/dendrites/blob/master/src/it/scala/com/github/garyaiki/dendrites/cassandra/Playlists.scala))

```scala
val bndStmt = new CassandraBind(Playlists.playlistsPrepQuery(session, schema), playlistToBndQuery)
val query = new CassandraQuery(session)
val paging = new CassandraPaging(10)
def toPlaylists: Flow[Seq[Row], Seq[Playlist], NotUsed] =
  Flow[Seq[Row]].map(Playlists.rowsToPlaylists)

val runnableGraph = source
  .via(bndStmt)
  .via(query).via(paging)
  .via(toPlaylists)
  .to(sink)
```

###### Cassandra insert, delete
[CassandraSink](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraSink.scala) executes delete and insert BoundStatements that don’t return a useful ResultSet. It also wraps the Java driver and calls it asynchronously.

```scala
val bndStmt = new CassandraBind(Playlists.playlistsPrepInsert(session, schema), playlistToBndInsert)
val sink = new CassandraSink(session)
val runnableGraph = source.via(bndStmt).to(sink)
```

###### Cassandra update

Updating any database risks updating dirty data (it's updated since your last read). With [eventually consistent databases](https://en.wikipedia.org/wiki/Eventual_consistency) there's added risk. [CassandraRetrySink](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraRetrySink.scala) uses [Lightweight Transactions](http://docs.datastax.com/en/cassandra/2.1/cassandra/dml/dml_ltwt_transaction_c.html) with [conditional statements](http://docs.datastax.com/en/dse/5.1/cql/cql/cql_using/useScanPartition.html) and [optimistic locking](http://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBMapper.OptimisticLocking.html). Your data must have a version number and your statement has a query to check it. If current, update is executed. If not, it uses the current version and retries (with exponential backoff). This is slower than insert: try to design for insert over update.

###### Cassandra conditional flows
[CassandraConditional](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraConditional.scala) returns a ResultSetFuture with just one Row, its first column is "applied". The Row is wrapped in an Option and pushed to the next stage to handle the result.

[CassandraKeyValueFlow](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraKeyValueFlow.scala) also executes conditional statements. On Success, the input key/case class value is pushed. On fail after exhausting retries the stage fails stopping the stream. Useful where this stage is a service and downstream logs the event. 

###### Cassandra stand alone functions
There are several [functions](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/package.scala) for Cassandra cluster, schema, session, and logging that can be used with or without Akka Streams.

