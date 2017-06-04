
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


###### Kafka, Avro streaming
[Kafka Avro](https://github.com/garyaiki/dendrites/wiki/KafkaAvro)

###### Cassandra streaming
[Cassandra](https://github.com/garyaiki/dendrites/wiki/Cassandra)

###### Akka HTTP streaming
[Http Json](https://github.com/garyaiki/dendrites/wiki/HttpJson)

###### Algebird hashing statistics and Akka Agents
Combine Twitter [Algebird](https://github.com/twitter/algebird) approximators with [Agents](http://doc.akka.io/docs/akka/2.4/scala/agents.html)

![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/AlgebirdApproximatorsAgentsFlow.png?raw=true)
[AveragedValue](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/AveragedValue.scala), [CountMinSketch](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/CountMinSketch.scala), [DecayedValue](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/DecayedValue.scala), [HyperLogLog](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/HyperLogLog.scala), and [QTree](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/QTree.scala) hash sequences of streaming values and produce approximate statistics. Agents are then used to make these running approximations globally readable and updatable.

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

Functions are also provided to use Algebird's [BloomFilter](https://github.com/twitter/algebird/blob/develop/algebird-core/src/main/scala/com/twitter/algebird/BloomFilter.scala) to quickly ensure a word is not in a dictionary or a set of words.

###### Running an Akka Stream within an Actor
[CallStream](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/stream/actor/CallStream.scala) is a generic Actor that runs streams.

![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/RunnableGraph4Actor.png?raw=true)

The stream must begin with a [SourceQueue](http://doc.akka.io/docs/akka/2.4/scala/stream/stages-overview.html#queue) which is offered messages as the actor receives them. The SourceQueue immediately returns an OfferResult Future that is piped back to the actor's `offerResultHandler`. It does nothing if the queue accepted the message, or logs a warning if the message was dropped, or throws an exception if the queue is unable to accept it. CallStream is constructed with a runnable graph that must have a SourceQueue but is otherwise free to have any flow stages and any sink.

[CallStreamSupervisor](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/stream/actor/CallStreamSupervisor.scala) is a generic actor supervisor that creates CallStream with a RunnableGraph and handles its errors. If CallStream’s offerResultHandler throws an exception CallStreamSupervisor has a decider that will either Restart CallStream, Stop it, or Escalate the exception. Messages received by CallStreamSupervisor are forwarded to CallStream. Actors sending messages directly to CallStream should put a DeathWatch on it.

CallStream and CallStreamSupervisor are provided for convenience, users are free to combine actors and streams in other ways.

###### Actor Ref used as a stream's sink
An Actor [Supervisor](http://doc.akka.io/docs/akka/2.4/scala/fault-tolerance.html) can create both an actor running a stream and another actor used as its Sink.
![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/RunnableGraph2Actors.png?raw=true)

[Sink.actorRef](http://doc.akka.io/docs/akka/2.4/scala/stream/stages-overview.html#actorRef) forwards the message pushed from the last flow to another actor. The supervisor creates the sink actor then the stream actor with the sink actorRef. [DeathWatch](http://doc.akka.io/docs/akka/2.4.11/scala/actors.html#Lifecycle_Monitoring_aka_DeathWatch) is put on the sink actor, when it dies, the stream actor is restarted with a new actorRef. [example](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/examples/account/http/stream/actor/ParallelCallSupervisor.scala)


