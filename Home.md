
<p >
<img align="right"src="https://github.com/garyaiki/dendrites/blob/master/docs/png/ADJ0HT.png?raw=true"/>
</p>

## Dendrites
A Scala library for building Reactive systems with Akka Streams, HTTP, Actors, and Agents, Kafka, Cassandra, Twitter's Algebird, Spray, and Avro. It offers functions, streaming sources, flows, and sinks, and examples of runnable streams that blend generic with custom code.

Synchronous blocking software is played out: it's ill suited to multi-core cpu's, limits throughput, wastes hardware, and scaling quickly runs into Amdahl's law. But it's a daunting leap to start building resilient reliable systems with message passing concurrency, functional programming, and streaming.

This library shortens the leap with stepping stones. They can be used as is and as bases for customization. Streams with integration, aggregation, persistence, and flyweight analytics can be used to make traditional systems somewhat Reactive, create Microservices, aggregate external services, and things on the Internet of Things. It also offers a finer grained interleaving of common and custom code.

I believe [Reactive](http://www.reactivemanifesto.org) programming techniques offer a formidable competitive advantage in capability and efficiency.

##### Introduction
This began as a scratchpad to workout how to build systems with Scala and Akka. It sprang a surprising set of nice surprises:

Asynchronous, concurrent programming is no longer forbidding. Stand alone functions are completely testable and composing them with Akka Streams is testable and debuggable. Previously, I'd used Java Concurrency sparingly to avoid errors that hide until production. And I found business logic in Akka Actors hard to debug and hard to reuse. Akka Streams use Actors underneath but it's a nicer programming model: I write business logic functions, test them, plug them into stages, plug stages into streams, and test those. Entire streams can be passed around. Akka Streams' backpressure keeps fast stages from overrunning slow ones.

Programing teams short of experienced Scala developers can be productive and confident. Those new to Scala can climb a ladder of skill starting with stand alone functions then progressively add techniques and libraries instead of being overwhelmed by too many functional programming concepts and Akka libraries up front.

Akka Stream’s stages make for an elegant way to call external services in parallel and proceed when all their results are ready. 

Coding with source, flow, and sink stages helps disentangle generic from custom code. Streams become a mix of generic, reusable stages and custom ones. 

Stream stages are simple to modify: they don’t have much code and changing one doesn't force a cascade of other changes. Stages are small enough to be opinionated and [YAGNI](http://xp.c2.com/YouArentGonnaNeedIt.html), they don't have to bloat with code users might want. A stage can be customized without needing to understand more than a few lines of code. 

[Kafka](https://engineering.linkedin.com/kafka/benchmarking-apache-kafka-2-million-writes-second-three-cheap-machines) and Akka Streams can be integrated with with nothing but Kafka’s Java Driver. Sources and Sinks connect to Kafka Brokers which may be used as a hub between systems, as a buffer that doesn't overflow, or as part of heterogenous systems with different types of interconnections. [Backpressure](http://www.reactivemanifesto.org/glossary#Back-Pressure) is used to ensure a stream has successfully processed messages polled by Kafka.

[Cassandra](https://academy.datastax.com/resources/brief-introduction-apache-cassandra) and Akka Streams can be integrated with with nothing but Cassandra’s Java Driver. Cassandra's BoundStatement gives streams a generic way to call Cassandra from query or sink stages.

[Akka HTTP](https://blog.knoldus.com/2016/08/04/introduction-to-akka-http/) has a beautiful domain specific language for servers which are easy to write and readable, even for non-programmers. Its client API enables non-blocking client request and response handlers to be composed from mostly generic functions and flow stages.

Spray with Akka HTTP can marshal case classes to Json Http requests and unmarshal Http responses to case classes with a few lines of code.

Twitter’s [Algebird](https://github.com/twitter/algebird/wiki) has featherweight hashing components that provide approximate statistics on streaming data in near real time.

Akka [Agents](http://doc.akka.io/docs/akka/2.4/scala/agents.html) can make those statistics globally and concurrently available.

##### Sources, Sinks, and Flows that can be plugged into custom streams

###### Non blocking HTTP Get requests
![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/TypedQuery%26TypedResponseFlow.png?raw=true)

[TypedQueryFlow](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/stream/TypedQueryFlow.scala) curries [typedQuery](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/package.scala), its first argument list is initialized in the flow’s constructor. This is the common part of a Get request URL and a mapping function, either `caseClassToGetQuery` or a custom one.

When TypedQueryFlow receives a case class, it’s passed to `typeQuery`'s second argument list. The mapping function maps class fields into the query string. Then there's a non-blocking call to the server which immediately returns an HttpResponse Future.

[mapAsync](http://doc.akka.io/docs/akka/2.4/scala/stream/stages-overview.html#mapAsync) is one of Akka Streams' built in stages, it makes the call and handles completion of the Future.

[TypedResponseFlow](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/stream/TypedResponseFlow.scala) curries [typedResponse](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/package.scala), the first argument list takes [custom functions mapping the response](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/examples/account/http/BalancesService.scala), if the HttpResponse's content type is ‘json', `mapRight` unmarshalls it to a case class, if its content type is ‘plain’, or there was an error, `mapLeft` extracts the error message.

[BalancesProtocols](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/examples/account/http/BalancesService.scala) example shows [Spray Json marshalling and unmarshalling](http://doc.akka.io/docs/akka/2.4/scala/http/common/json-support.html#akka-http-spray-json) with case classes. A user defines functions to map errors to strings and good results to case classes.

```scala
def mapPlain(entity: HttpEntity): Future[Left[String, Nothing]] = {
  Unmarshal(entity).to[String].map(Left(_))
}

def mapChecking(entity: HttpEntity): Future[Right[String, AnyRef]] = {
  Unmarshal(entity).to[CheckingAccountBalances[BigDecimal]].map(Right(_))
}
```

Then specify the server's base URL, the request's path, then create query and response flows, and construct the composite flow. Then, you can optionally add a Supervision decider for error handling. `TypedQueryResponse` defines a decider in its companion object or use your own.

```scala
val baseURL = clientConfig.baseURL
val requestPath = clientConfig.requestPath
val queryFlow = new TypedQueryFlow(baseURL, requestPath,caseClassToGetQuery)
val responseFlow = new TypedResponseFlow(mapPlain, mapChecking)

val tqr = new TypedQueryResponseFlow(queryFlow, responseFlow)

def flow: Flow[Product, Either[String, AnyRef], NotUsed] = {
  val flow = tqr.flow
  flow.withAttributes(ActorAttributes.supervisionStrategy(decider))
}
```

[TypedQueryResponseFlow](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/stream/TypedQueryResponseFlow.scala) composes `TypedQuery` and `TypedResponse` to a single flow.

![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/TypedQueryResponseFlow.png?raw=true)

Request case class in, result case class out, non-blocking

###### Non-blocking calls to parallel services and combined responses.
![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/ParallelHttpFlow.png?raw=true)

[ZipWith](http://doc.akka.io/docs/akka/2.4/scala/stream/stages-overview.html#zipWithN) takes outputs of all services and pushes them as a tuple when they are all ready.

```scala
def zipper = ZipWith((in0: Either[String, AnyRef],
  in1: Either[String, AnyRef],
  in2: Either[String, AnyRef]) => (in0, in1, in2))

val ccf = new CheckingCallFlow
val mmcf = new MoneyMarketCallFlow
val scf = new SavingsCallFlow

import GraphDSL.Implicits._
// Create Graph in Shape of a Flow
val flowGraph = GraphDSL.create() { implicit builder =>
  val bcast: UniformFanOutShape[Product, Product] =     builder.add(Broadcast[Product](3))
  val check: FlowShape[Product,Either[String, AnyRef]] = builder.add(ccf.flow)
  val mm: FlowShape[Product,Either[String, AnyRef]] = builder.add(mmcf.flow)
  val savings: FlowShape[Product,Either[String, AnyRef]] = builder.add(scf.flow)
  val zip = builder.add(zipper)

  bcast ~> check ~> zip.in0
  bcast ~> mm ~> zip.in1
  bcast ~> savings ~> zip.in2
  FlowShape(bcast.in, zip.out)
}.named("calls")
// Cast Graph to Flow
val asFlow = Flow.fromGraph(flowGraph)
// Map tuple3 from flowGraph
val fgLR = GraphDSL.create() { implicit builder =>
  val fgCalls = builder.add(asFlow)
  val fgLR = builder.add(leftRightFlow) // results combiner

  fgCalls ~> fgLR
  FlowShape(fgCalls.in, fgLR.outlet)
}.named("callsLeftRight")
val wrappedCallsLRFlow = Flow.fromGraph(fgLR)
```

###### Kafka as a stream source
A Kafka Source stream polls Kafka, enqueues returned records, then dequeues a record on each downstream pull, it extracts a record's message value, deserializes the value to a case class. Backpressure tells the source how many records have been processed. Backpressure and Kafka commit are used together to ensure all records were processed by the stream or re-polls them if a record failed to be processed.

![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/KafkaSourceStream.png?raw=true)
[KafkaSource](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/kafka/stream/KafkaSource.scala) constructs a [KafkaConsumer](http://kafka.apache.org/0100/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) which polls Kafka. It pushes  [ConsumerRecords](http://kafka.apache.org/0100/javadoc/org/apache/kafka/clients/consumer/ConsumerRecords.html), which contains all records the poll returned. If either Kafka's poll or commit methods throw a retriable exception the method is retried with [exponential backoff](https://en.wikipedia.org/wiki/Exponential_backoff) delays. 

[consumerRecordsFlow](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/kafka/stream/package.scala) enqueues every ConsumerRecord and pushes the queue.

[ConsumerRecordQueue](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/kafka/stream/ConsumerRecordQueue.scala) pushes one record downstream each time it is pulled. It only pulls from upstream when the queue is empty.

[consumerRecordValueFlow](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/kafka/stream/package.scala) extracts the value from each [ConsumerRecord](http://kafka.apache.org/0100/javadoc/org/apache/kafka/clients/consumer/ConsumerRecord.html)

[AvroDeserializer](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/avro/stream/AvroDeserializer.scala) is created with a user’s Avro schema and a user defined function that maps an Avro [GenericRecord](http://avro.apache.org/docs/current/api/java/org/apache/avro/generic/GenericRecord.html) to a case class ([example](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/examples/account/avro/package.scala)).

When all records have passed completely through the stream, `ConsumerRecordQueue` pulls from upstream causing `KafkaSource` to commit the offsets of messages polled and then it polls again returning new records.

An exception thrown in the stream (other than a [RetriableException](http://kafka.apache.org/0100/javadoc/index.html?org/apache/kafka/clients/producer/KafkaProducer.html) in KafkaSource) should stop the stream. This is default behavior. Stopping the stream means KafkaSource doesn’t commit offsets so records in a failed stream will be polled again. Restart and Resume after failure in a Kafka Source stream **will** cause a commit, so don't add a decider with a Restart or Resume here.

```scala
val accountConsumerConfig = AccountConsumer // configures, creates KafkaConsumer
/** Kafka poll and commit block, adding a dispatcher avoids possible thread starvation */
val dispatcher = ActorAttributes.dispatcher("dendrites.blocking-dispatcher")
val kafkaSource = KafkaSource[String, Array[Byte]](accountConsumerConfig)
  .withAttributes(dispatcher)
val consumerRecordQueue = new ConsumerRecordQueue[String, Array[Byte]]()
val deserializer = new AvroDeserializer("getAccountBalances.avsc", genericRecordToGetAccountBalances)
val runnableGraph = kafkaSource
  .via(consumerRecordsFlow[String, Array[Byte]])
  .via(consumerRecordQueue)
  .via(consumerRecordValueFlow)
  .via(deserializer)
  .via(userFlows) // custom flows here
  .to(sink)
```

###### Split Kafka streams by Topic Partition
Kafka [TopicPartitions](http://kafka.apache.org/0100/javadoc/org/apache/kafka/common/TopicPartition.html) can be processed in parallel, ConsumerRecords can be split into 2 to 22 parallel streams, one per topic partition.
![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/2PartitionKafkaSourceStream.png?raw=true)
[dualConsumerRecordsFlow](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/kafka/stream/package.scala) takes a ConsumerRecords for 2 TopicPartitions and enqueues them in 2 queues and pushes them as a [Tuple2](http://www.scala-lang.org/api/current/index.html#scala.Tuple2).

[Unzip](http://doc.akka.io/docs/akka/2.4/scala/stream/stages-overview.html#unzip) is a built in Akka Stream stage that splits the tuple into 2 outputs.

The rest of the stages are the same but duplicated in parallel.

[tripleConsumerRecordsFlow](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/kafka/stream/package.scala) is provided to extract 3 Topic Partitions.

###### Kafka as a stream sink
A Kafka [Sink](http://doc.akka.io/docs/akka/2.4/scala/stream/stream-flows-and-basics.html#Defining_and_running_streams) stream serializes case classes, asynchronously calls Kafka's send method and handles errors.

![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/KafkaSinkStream.png?raw=true)

[AvroSerializer](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/avro/stream/AvroSerializer.scala) takes a user’s Avro schema and a serialize function. [ccToByteArray](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/avro/package.scala) can serialize case classes that just have simple field types to a byte array. Case classes with complex fields need a user defined serialize function.

[KafkaSink](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/kafka/stream/KafkaSink.scala) needs no user defined code other than [KafkaProducer](http://kafka.apache.org/0100/javadoc/index.html?org/apache/kafka/clients/producer/KafkaProducer.html) settings in a custom subclass of [ProducerConfig](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/kafka/ProducerConfig.scala). The sink asynchronously writes to Kafka. The Java driver immediately returns a [Guava ListenableFuture](https://github.com/google/guava/wiki/ListenableFutureExplained) with a Kafka [Callback](http://kafka.apache.org/0100/javadoc/org/apache/kafka/clients/producer/Callback.html). Success invokes an Akka [AsyncCallback](http://doc.akka.io/docs/akka/2.4/scala/stream/stream-customize.html#Using_asynchronous_side-channels) that pulls from upstream. Failure invokes an AsyncCallback that invokes a Supervision [Decider](http://doc.akka.io/docs/akka/2.4.11/scala/stream/stream-error.html). Stop exceptions stop the stream. Kafka’s [RetriableException](http://kafka.apache.org/0100/javadoc/org/apache/kafka/connect/errors/RetriableException.html)s are retried with [exponential backoff](https://en.wikipedia.org/wiki/Exponential_backoff) delays. Whew!

```scala
val ap = AccountProducer // example custom configured KafkaProducer
val serializer = new AvroSerializer("getAccountBalances.avsc", ccToByteArray)
val sink = KafkaSink[String, Array[Byte]](ap)
val runnableGraph = source.via(serializer).to(sink)
```


###### Querying Cassandra
Querying [Cassandra](http://cassandra.apache.org) uses mostly generic flows with Datastax’s [Java Driver](http://docs.datastax.com/en/developer/java-driver//3.1/)

![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraQueryStream.png?raw=true)

[PreparedStatements](http://docs.datastax.com/en/developer/java-driver//3.1/manual/statements/prepared/) can be parsed by Cassandra before the stream runs. [CassandraBind](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraBind.scala) flow binds message values to the PreparedStatement with a user defined function. The [BoundStatement](http://docs.datastax.com/en/drivers/java/3.1/com/datastax/driver/core/BoundStatement.html) is pushed to the next stage.

[CassandraQuery](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraQuery.scala) is a generic flow that asynchronously executes the BoundStatement. The Java driver immediately returns a [ResultSet Future](http://docs.datastax.com/en/drivers/java/3.1/com/datastax/driver/core/ResultSetFuture.html) which extends Guava's [ListenableFuture](https://github.com/google/guava/wiki/ListenableFutureExplained). It is converted to a Scala Future and uses its onComplete. Success invokes an Akka [AsyncCallback](http://doc.akka.io/docs/akka/2.4/scala/stream/stream-customize.html#Using_asynchronous_side-channels) which pushes the ResultSet. Failure invokes an AsyncCallback which fails the stage.

[CassandraPaging](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraPaging.scala) is a generic flow that pushes a user specified page size Sequence of [Row](http://docs.datastax.com/en/drivers/java/3.1/com/datastax/driver/core/Row.html) from the ResultSet.

A built in Akka Stream map flow takes a user defined function to map Rows to case classes. [ScalaCass](https://github.com/thurstonsand/scala-cass) does the mapping ([example](https://github.com/garyaiki/dendrites/blob/master/src/it/scala/com/github/garyaiki/dendrites/cassandra/Playlists.scala))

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

###### Cassandra insert, delete, update
[Cassandra](http://cassandra.apache.org) delete, insert, update calls that don’t push a [ResultSet](http://docs.datastax.com/en/drivers/java/3.1/com/datastax/driver/core/ResultSet.html) using [Datastax’s Java Driver](http://docs.datastax.com/en/developer/java-driver//3.1/)
![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/CassandraSinkStream.png?raw=true)

[CassandraBind](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraBind.scala) flow binds message values to the PreparedStatement with a user defined function. The [BoundStatement](http://docs.datastax.com/en/drivers/java/3.1/com/datastax/driver/core/BoundStatement.html) is pushed to the next stage.

[CassandraSink](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/stream/CassandraSink.scala) is a generic sink that asynchronously executes the BoundStatement. The Java driver immediately returns a [ResultSet Future](http://docs.datastax.com/en/drivers/java/3.1/com/datastax/driver/core/ResultSetFuture.html) which extends [Guava ListenableFuture](https://github.com/google/guava/wiki/ListenableFutureExplained). It is converted to a Scala Future and uses its onComplete. Success invokes an Akka Stream [AsyncCallback](http://doc.akka.io/docs/akka/2.4/scala/stream/stream-customize.html#Using_asynchronous_side-channels). Failure invokes an AsyncCallback which fails the stage. The ResultSet is not pushed by the sink.

```scala
val bndStmt = new CassandraBind(Playlists.playlistsPrepInsert(session, schema), playlistToBndInsert)
val sink = new CassandraSink(session)
val runnableGraph = source.via(bndStmt).to(sink)
```
[Convenience functions](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/cassandra/package.scala) for Cassandra cluster, schema, session, logging are provided.

###### Algebird hashing statistics and Akka Agents
Combine Twitter [Algebird](https://github.com/twitter/algebird) approximators with [Agents](http://doc.akka.io/docs/akka/2.4/scala/agents.html)

![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/AlgebirdApproximatorsAgentsFlow.png?raw=true)
[AveragedValue](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/AveragedValue.scala), [CountMinSketch](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/CountMinSketch.scala), [DecayedValue](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/DecayedValue.scala), [HyperLogLog](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/HyperLogLog.scala), and [QTree](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/QTree.scala) are fast hashing approximators. Agents make these running totals globally readable and updatable.

```scala
// Zip input agent update Futures, waits for all to complete
def zipper: ZipWith5[Future[AveragedValue], Future[CMS[A]], Future[Seq[DecayedValue]], Future[HLL], Future[QTree[A]], (Future[AveragedValue], Future[CMS[A]], Future[Seq[DecayedValue]], Future[HLL], Future[QTree[A]])] = ZipWith((in0: Future[AveragedValue],
  in1: Future[CMS[A]],
  in2: Future[Seq[DecayedValue]],
  in3: Future[HLL],
  in4: Future[QTree[A]]) => (in0, in1, in2, in3, in4))

// Graph to broadcast to update agent composite sinks
val approximators = GraphDSL.create() { implicit builder =>
  val bcast: UniformFanOutShape[Seq[A], Seq[A]] = builder.add(Broadcast[Seq[A]](5))
  val avg = builder.add(AveragedAgentFlow.compositeFlow(avgAgent))
  val cms = builder.add(CountMinSketchAgentFlow.compositeFlow(cmsAgent))
  val dvt = builder.add(DecayedValueAgentFlow.compositeFlow(dcaAgent, time))
  val hll = builder.add(HyperLogLogAgentFlow.compositeFlow(hllAgent))
  val qtaf = new QTreeAgentFlow(qtAgent)
  val qtrAg = builder.add(qtaf)
  val zip = builder.add(zipper)

  bcast ~> avg ~> zip.in0
  bcast ~> cms ~> zip.in1
  bcast ~> dvt ~> zip.in2
  bcast ~> hll ~> zip.in3
  bcast ~> qtrAg ~> zip.in4
  FlowShape(bcast.in, zip.out)
}.named("parallelApproximators")
```

Functions for Algebird's [BloomFilter](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/BloomFilter.scala) are also provided.

###### Running a stream in an Actor
[CallStream](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/stream/actor/CallStream.scala) is a generic Actor that runs streams.

![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/RunnableGraph4Actor.png?raw=true)

[SourceQueue](http://doc.akka.io/docs/akka/2.4/scala/stream/stages-overview.html#queue) is offered messages received by the actor one at a time, the queue immediately returns a Future OfferResult that is piped back to the actor. `offerResultHandler` does nothing if the message was accepted and pushed downstream, logs a warning if the message was dropped, throws an exception if the queue is closed, failures are logged and there exceptions thrown.

CallStream is constructed with a runnable graph with any flows and any sink.

[CallStreamSupervisor](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/stream/actor/CallStreamSupervisor.scala) is a generic supervisor that creates CallStream with a RunnableGraph and handles its errors. An error in the stream invokes a Supervision Decider when an error causes the stream to stop, the actor’s offerResultHandler throws an exception to the supervisor.

CallStreamSupervisor receives messages intended for CallStream and forwards them. This saves actors sending to CallStream from putting a DeathWatch on it.

###### Actor ref as a stream's sink
An Actor [Supervisor](http://doc.akka.io/docs/akka/2.4/scala/fault-tolerance.html) creates both an actor running a stream and an actor used as its Sink.
![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/RunnableGraph2Actors.png?raw=true)

[Sink.actorRef](http://doc.akka.io/docs/akka/2.4/scala/stream/stages-overview.html#actorRef) forwards the message pushed from the last flow to another actor. The supervisor creates the sink actor then the stream actor with the sink actorRef. [DeathWatch](http://doc.akka.io/docs/akka/2.4.11/scala/actors.html#Lifecycle_Monitoring_aka_DeathWatch) is put on the sink actor, when it dies, the stream actor is restarted with a new actorRef. [example](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/examples/account/http/stream/actor/ParallelCallSupervisor.scala)


