package io.chrisdavenport.rediculous

import cats.syntax.all._
import cats.effect._
import munit.CatsEffectSuite
import munit.catseffect._
import scala.concurrent.duration._
import _root_.io.chrisdavenport.whaletail.Docker
import _root_.io.chrisdavenport.whaletail.manager._
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port

class QueuedConnectionSpec extends CatsEffectSuite {
  val resource = Docker.default[IO].flatMap(client =>
    WhaleTailContainer.build(client, "redis", "latest".some, Map(6379 -> None), Map.empty, Map.empty)
      .evalTap(
        ReadinessStrategy.checkReadiness(
          client,
          _,
          ReadinessStrategy.LogRegex(".*Ready to accept connections.*\\s".r),
          30.seconds
        )
      )
  ).flatMap(container =>
    for {
      t <- Resource.eval(
        container.ports.get(6379).liftTo[IO](new Throwable("Missing Port"))
      )
      (hostS, portI) = t
      host <- Resource.eval(Host.fromString(hostS).liftTo[IO](new Throwable("Invalid Host")))
      port <- Resource.eval(Port.fromInt(portI).liftTo[IO](new Throwable("Invalid Port")))
    } yield (host, port)
  )
  val redisAddress = UnsafeResourceSuiteLocalDeferredFixture(
      "redisaddress",
      resource
  )
  override def munitFixtures: Seq[IOFixture[_]] = Seq(
    redisAddress
  )

  test("queued connection recovers after Redis stalls longer than redisRequestTimeout"){
    redisAddress().flatMap{ case (host, port) =>
      val admin = RedisConnection.direct[IO].withHost(host).withPort(port).build
      val queued = RedisConnection.queued[IO].withHost(host).withPort(port).withRedisRequestTimeout(500.millis).build
      (admin, queued).tupled.use{ case (admin, queued) =>
        val get = RedisCommands.get[RedisIO]("queued-stall").run(queued)
        for {
          _ <- RedisCommands.set[RedisIO]("queued-stall", "A").run(admin)
          _ <- get.assertEquals(Some("A"))
          // Stall every client for longer than redisRequestTimeout
          _ <- RedisCommands.clientpause[RedisIO](1500L).run(admin)
          during <- get.attempt
          _ = assert(during.isLeft, s"Expected a timeout while Redis is paused, got $during")
          _ <- IO.sleep(2.seconds)
          _ <- get.assertEquals(Some("A"))
          _ <- RedisCommands.del[RedisIO]("queued-stall").run(admin)
        } yield ()
      }
    }
  }
}
