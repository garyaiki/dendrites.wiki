### Akka HTTP, Json

Build HTTP streaming clients with pre-built HTTP stages and Spray Json mapping to case classes.

[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/TypedQueryFlow.png?raw=true" alt="TypedQueryFlow" width="20%" height="20%" title="input case class, output Future of HTTPResponse to Get query">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/stream/TypedQueryFlow.scala)
[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/TypedResponseFlow.png?raw=true" alt="TypedResponseFlow" width="20%" height="20%" title="input HTTPResponse, output Either Right is mapped case class Either Left is error message">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/stream/TypedResponseFlow.scala)
[<img src="https://github.com/garyaiki/dendrites/blob/master/docs/png/TypedQueryResponseFlow.png?raw=true" alt="TypedQueryResponseFlow" width="50%" height="50%" title="input case class, output Either Right is mapped case class Either Left is error message">](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/stream/TypedQueryResponseFlow.scala)

###### Akka HTTP servers
Akka HTTP's [routing DSL](http://doc.akka.io/docs/akka-http/current/scala/http/routing-dsl/index.html) is elegant and easy to read. [BalancesService](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/examples/account/http/BalancesService.scala) shows an example GET request handler.

###### POST, PUT, and DELETE methods
[Akka HTTP](http://doc.akka.io/docs/akka-http/current/scala/http/index.html) built-in components and examples fully support these methods on the client side.

###### Non blocking GET requests
![image](https://github.com/garyaiki/dendrites/blob/master/docs/png/TypedQuery%26TypedResponseFlow.png?raw=true)

[TypedQueryFlow](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/stream/TypedQueryFlow.scala) takes advantage of the natural (but unappreciated!) fit of [currying](http://docs.scala-lang.org/tutorials/tour/currying.html) and streaming. It's initialized with a base URL, base path, and mapping function. These don't change over the streams lifetime. They are the first parameter list of [typedQuery](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/package.scala), it becomes a curried function. Mapping  turns a case class into a fully constructed GET request. `caseClassToGetQuery` maps case classes with [basic argument types](http://www.artima.com/pins1ed/basic-types-and-operations.html). A custom function is needed with complex types.

When TypedQueryFlow pulls a case class, it’s passed to `typeQuery`'s second argument list. Case class fields are mapped to a complete request string. An [HTTPRequest](http://doc.akka.io/api/akka-http/current/akka/http/scaladsl/model/HttpRequest.html) is sent to the server, returning an [HttpResponse](http://doc.akka.io/api/akka-http/current/akka/http/scaladsl/model/HttpResponse.html) Future.

[mapAsync](http://doc.akka.io/docs/akka/current/scala/stream/stages-overview.html#mapasync) is one of Akka Streams' built in stages, it makes the call, handles completion of the Future and pushes the HTTPResponse.

[TypedResponseFlow](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/stream/TypedResponseFlow.scala) also marries currying to streaming. HTTP can throw exceptions or return an error messages. Scala's [Either](http://www.scala-lang.org/api/current/scala/util/Either.html) fits here: Left for errors, Right for Json values.

[typedResponse](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/http/package.scala), first argument list takes [custom functions mapping the response](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/examples/account/http/BalancesService.scala), if the HttpResponse's content type is ‘json', `mapRight` unmarshalls it to a case class, if its content type is ‘plain’, or there was an error, `mapLeft` extracts the error message.

[BalancesProtocols](https://github.com/garyaiki/dendrites/blob/master/src/main/scala/com/github/garyaiki/dendrites/examples/account/http/BalancesService.scala) shows [Spray Json marshalling and unmarshalling](http://doc.akka.io/docs/akka-http/10.0.7/scala/http/common/json-support.html#spray-json-support) with case classes. A user defines functions to map errors to strings and good results to case classes.

```scala
def mapPlain(entity: HttpEntity): Future[Left[String, Nothing]] = {
  Unmarshal(entity).to[String].map(Left(_))
}

def mapChecking(entity: HttpEntity): Future[Right[String, AnyRef]] = {
  Unmarshal(entity).to[CheckingAccountBalances[BigDecimal]].map(Right(_))
}
```

Then specify the server's base URL, request path, query and response flows, and construct the composite flow. You can optionally add a [Supervision](http://doc.akka.io/docs/akka/current/scala/stream/stream-error.html) decider for error handling. `TypedQueryResponse` defines a decider in its companion object or use your own.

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

[ZipWith](http://doc.akka.io/docs/akka/current/scala/stream/stages-overview.html#zipWith) takes outputs of all services and pushes them as a tuple when they are all ready.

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