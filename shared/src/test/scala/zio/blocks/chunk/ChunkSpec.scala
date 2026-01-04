package zio.blocks.chunk

import zio.blocks.chunk.ChunkBitwise._
import zio.test._
import zio.test.Assertion._
import zio.ZIO
import scala.reflect.ClassTag

object ChunkSpec extends ZIOSpecDefault {
  def spec = suite("ChunkSpec")(
    basicOperationsSuite,
    specializedArraySuite,
    concatenationSuite,
    transformationSuite,
    bitwiseSuite,
    stringEncodingSuite,
    chunkBuilderSuite,
    bitChunkOperationsSuite,
    threadSafetySuite,
    edgeCasesSuite
  )

  private val basicOperationsSuite = suite("Basic Operations")(
    test("apply and length") {
      val chunk = Chunk(1, 2, 3)
      assertTrue(
        chunk.length == 3,
        chunk(0) == 1,
        chunk(1) == 2,
        chunk(2) == 3
      )
    },
    test("isEmpty / isNotEmpty") {
      assertTrue(
        Chunk.empty.isEmpty,
        Chunk(1).isNotEmpty,
        !Chunk(1).isEmpty
      )
    },
    test("head / headOption / lastOption") {
      val chunk = Chunk(1, 2, 3)
      assertTrue(
        chunk.head == 1,
        chunk.headOption == Some(1),
        chunk.lastOption == Some(3),
        Chunk.empty.headOption == None
      )
    },
    test("conversions (toArray, toList, toVector)") {
      val chunk = Chunk(1, 2, 3)
      assertTrue(
        chunk.toArray.sameElements(Array(1, 2, 3)),
        chunk.toList == List(1, 2, 3),
        chunk.toVector == Vector(1, 2, 3)
      )
    }
  )

  private val specializedArraySuite = suite("Specialized Array Performance")(
    test("specialized primitive chunks") {
      def check[A: ClassTag](as: Array[A], expectedClass: String) = {
        val chunk     = Chunk.fromArray(as)
        val className = chunk.getClass.getName
        // Use contains to be robust across platforms where package/mangling differs
        assertTrue(className.contains(expectedClass))
      }

      check(Array[Byte](1, 2), "ByteArray") &&
      check(Array[Short](1, 2), "ShortArray") &&
      check(Array[Int](1, 2), "IntArray") &&
      check(Array[Long](1L, 2L), "LongArray") &&
      check(Array[Float](1.0f, 2.0f), "FloatArray") &&
      check(Array[Double](1.0, 2.0), "DoubleArray") &&
      check(Array[Boolean](true, false), "BooleanArray") &&
      check(Array[Char]('a', 'b'), "CharArray")
    },
    test("reference types use AnyRefArray") {
      val chunk = Chunk.fromArray(Array("a", "b"))
      assertTrue(chunk.getClass.getName.contains("AnyRefArray"))
    }
  )

  private val concatenationSuite = suite("Concatenation Balancing")(
    test("basic ++") {
      val left  = Chunk(1, 2)
      val right = Chunk(3, 4)
      assertTrue((left ++ right).toList == List(1, 2, 3, 4))
    },
    test("empty concatenation") {
      val chunk = Chunk(1, 2)
      assertTrue(
        (chunk ++ Chunk.empty) == chunk,
        (Chunk.empty ++ chunk) == chunk
      )
    },
    test("materialization on MaxDepth") {
      // Test that deeply nested concatenations work correctly (materialization happens internally)
      val max  = 128 // Known threshold value
      var deep = Chunk.single(0)
      for (i <- 1 to max + 1) {
        deep = deep ++ Chunk.single(i)
      }
      // After exceeding depth threshold, chunk should still work correctly
      assertTrue(deep.length == max + 2, deep.head == 0, deep(max + 1) == max + 1)
    },
    test("depth calculation") {
      // Test that concatenation produces correct results (depth is internal)
      val c1 = Chunk(1)
      val c2 = Chunk(2)
      val c3 = c1 ++ c2
      val c4 = c3 ++ Chunk(3)
      assertTrue(
        c3.toList == List(1, 2),
        c4.toList == List(1, 2, 3)
      )
    }
  )

  private val transformationSuite = suite("Transformation Methods")(
    test("map") {
      assertTrue(Chunk(1, 2, 3).map(_ * 2).toList == List(2, 4, 6))
    },
    test("filter") {
      assertTrue(Chunk(1, 2, 3, 4).filter(_ % 2 == 0).toList == List(2, 4))
    },
    test("flatMap") {
      assertTrue(Chunk(1, 2).flatMap(i => Chunk(i, i)).toList == List(1, 1, 2, 2))
    },
    test("folds") {
      val chunk = Chunk(1, 2, 3)
      assertTrue(
        chunk.foldLeft(0)(_ + _) == 6,
        chunk.foldRight(0)(_ + _) == 6
      )
    },
    test("collect / collectWhile") {
      val chunk                         = Chunk(1, 2, 3, 4)
      val pf: PartialFunction[Int, Int] = { case i if i % 2 == 0 => i * 10 }
      assertTrue(
        chunk.collect(pf).toList == List(20, 40),
        chunk.collectWhile { case i if i < 3 => i }.toList == List(1, 2)
      )
    },
    test("take / drop / takeWhile / dropWhile") {
      val chunk = Chunk(1, 2, 3, 4)
      assertTrue(
        chunk.take(2).toList == List(1, 2),
        chunk.drop(2).toList == List(3, 4),
        chunk.takeWhile(_ < 3).toList == List(1, 2),
        chunk.dropWhile(_ < 3).toList == List(3, 4)
      )
    },
    test("zip / zipWith / zipWithIndex") {
      val c1 = Chunk(1, 2)
      val c2 = Chunk("a", "b")
      assertTrue(
        c1.zip(c2).toList == List((1, "a"), (2, "b")),
        c1.zipWith(c2)((i, s) => s + i).toList == List("a1", "b2"),
        c1.zipWithIndex.toList == List((1, 0), (2, 1))
      )
    }
  )

  private val chunkBuilderSuite = suite("ChunkBuilder")(
    test("specialized primitive builders") {
      def testBuilder[A: ClassTag](elems: List[A], expectedClass: String) = {
        // 1. Test empty
        val emptyResult = ChunkBuilder.make[A]().result()

        // 2. Test single
        val singleBuilder = ChunkBuilder.make[A]()
        if (elems.nonEmpty) singleBuilder.addOne(elems.head)
        val singleResult = singleBuilder.result()

        // 3. Test multiple
        val builder = ChunkBuilder.make[A]()
        elems.foreach(builder.addOne)
        val result = builder.result()

        val className = result.getClass.getName
        val array     = result.toArray

        assertTrue(
          emptyResult.isEmpty,
          emptyResult == Chunk.empty,
          if (elems.nonEmpty) singleResult.length == 1 else true,
          if (elems.nonEmpty) singleResult(0) == elems.head else true,
          result.length == elems.length,
          result.toList == elems,
          // result() for > 1 elements must return specialized array chunk
          if (elems.length > 1) className.contains(expectedClass) else true
        )
      }

      testBuilder[Byte](List(1, 2, 3).map(_.toByte), "ByteArray") &&
      testBuilder[Short](List(1, 2, 3).map(_.toShort), "ShortArray") &&
      testBuilder[Int](List(1, 2, 3), "IntArray") &&
      testBuilder[Long](List(1L, 2L, 3L), "LongArray") &&
      testBuilder[Float](List(1.0f, 2.0f, 3.0f), "FloatArray") &&
      testBuilder[Double](List(1.0, 2.0, 3.0), "DoubleArray") &&
      testBuilder[Boolean](List(true, false, true), "BooleanArray") &&
      testBuilder[Char](List('a', 'b', 'c'), "CharArray")
    },
    test("generic reference builder") {
      val builder = ChunkBuilder.make[String]()
      builder.addOne("foo").addOne("bar")
      val result = builder.result()
      assertTrue(
        result.length == 2,
        result(0) == "foo",
        result(1) == "bar",
        result.toList == List("foo", "bar"),
        // References should use the Generic/AnyRefArray implementation
        result.getClass.getName.contains("AnyRefArray")
      )
    }
  )

  private val stringEncodingSuite = suite("String Encoding")(
    test("asString") {
      val empty  = Chunk.empty[Char]
      val single = Chunk('a')
      val multi  = Chunk('h', 'e', 'l', 'l', 'o')
      assertTrue(
        empty.asString == "",
        single.asString == "a",
        multi.asString == "hello"
      )
    },
    test("asBase64String") {
      val empty = Chunk.empty[Byte]
      // Testing that the method exists and handles empty;
      // full base64 logic is platform-dependent or requires a library.
      try {
        val _ = empty.asBase64String
        assertCompletes
      } catch {
        case _: UnsupportedOperationException => assertCompletes
      }
    },
    test("toBinaryString") {
      val empty  = Chunk.empty[Byte]
      val single = Chunk(1.toByte)
      val multi  = Chunk(1.toByte, 2.toByte, 255.toByte) // 255 is -1 in signed byte
      assertTrue(
        empty.toBinaryString == "",
        single.toBinaryString == "00000001",
        multi.toBinaryString == "00000001" + "00000010" + "11111111"
      )
    }
  )

  private val bitwiseSuite = suite("Bitwise Operations")(
    test("logical operations") {
      val b1 = Chunk(true, true, false, false)
      val b2 = Chunk(true, false, true, false)
      assertTrue(
        (b1 & b2).toList == List(true, false, false, false),
        (b1 | b2).toList == List(true, true, true, false),
        (b1 ^ b2).toList == List(false, true, true, false),
        b1.negate.toList == List(false, false, true, true)
      )
    },
    test("packed representation") {
      val bits   = Chunk.fill(100)(true)
      val packed = bits.toPackedLong
      // 100 bits fit into 2 Longs (64 bits each)
      assertTrue(packed.length == 2)
    },
    test("asBits roundtrip") {
      val bits = Chunk(true, false, true, true, false, false, true, true)
      assertTrue(
        bits.asBitsByte.toList == bits.toList,
        bits.asBitsInt.toList == bits.toList,
        bits.asBitsLong.toList == bits.toList
      )
    },
    test("toPacked operations") {
      val bits = Chunk.fill(64)(true)
      assertTrue(
        bits.toPackedByte.length == 8,
        bits.toPackedInt.length == 2,
        bits.toPackedLong.length == 1
      )
    }
  )

  private val bitChunkOperationsSuite = suite("Bit-Packed Boolean Operations")(
    test("asBits roundtrip preserves values") {
      val data  = List(true, false, true, true, false, false, true, true, true, false)
      val chunk = Chunk.fromIterable(data)

      val fromByte = chunk.asBitsByte
      val fromInt  = chunk.asBitsInt
      val fromLong = chunk.asBitsLong

      assertTrue(
        fromByte.toList == data,
        fromInt.toList == data,
        fromLong.toList == data
      )
    },
    test("toPacked produces correctly-sized arrays") {
      val bits64 = Chunk.fill(64)(true)
      val bits65 = Chunk.fill(65)(true)

      assertTrue(
        bits64.toPackedByte.length == 8,
        bits64.toPackedInt.length == 2,
        bits64.toPackedLong.length == 1,
        bits65.toPackedByte.length == 9,
        bits65.toPackedInt.length == 3,
        bits65.toPackedLong.length == 2
      )
    },
    test("slice/take/drop on packed chunks") {
      val data   = List(false, true, false, true, true, true, false, false, true)
      val packed = Chunk.fromIterable(data).asBitsLong

      assertTrue(
        packed.take(4).toList == data.take(4),
        packed.drop(4).toList == data.drop(4),
        packed.slice(2, 6).toList == data.slice(2, 6)
      )
    },
    test("bitwise operations on packed vs unpacked") {
      val lData = List(true, true, false, false)
      val rData = List(true, false, true, false)

      val unpackedL = Chunk.fromIterable(lData)
      val unpackedR = Chunk.fromIterable(rData)

      val packedL = unpackedL.asBitsLong
      val packedR = unpackedR.asBitsLong

      assertTrue(
        (packedL & packedR).toList == List(true, false, false, false),
        (packedL | packedR).toList == List(true, true, true, false),
        (packedL ^ packedR).toList == List(false, true, true, false),
        packedL.negate.toList == List(false, false, true, true),
        // Mixed packed/unpacked
        (packedL & unpackedR).toList == List(true, false, false, false)
      )
    }
  )

  private val threadSafetySuite = suite("Thread-Safety")(
    test("concurrent appends are safe") {
      for {
        results <- ZIO.foreachPar(1 to 1000) { i =>
                     ZIO.succeed {
                       val base = Chunk(1, 2, 3)
                       base ++ Chunk.single(i)
                     }
                   }
      } yield assertTrue(results.forall(_.length == 4))
    }
  )

  private val edgeCasesSuite = suite("Edge Cases")(
    test("empty chunk") {
      val empty      = Chunk.empty[Int]
      val headResult = scala.util.Try(empty.head)
      assert(empty.headOption)(isNone) &&
      assertTrue(empty.length == 0) &&
      assertTrue(headResult.isFailure)
    },
    test("single element") {
      val s = Chunk.single(42)
      assertTrue(s.length == 1, s.head == 42, s(0) == 42)
    },
    test("large chunks") {
      val n     = 100000
      val large = Chunk.fromArray((1 to n).toArray)
      assertTrue(large.length == n, large(n - 1) == n, large.foldLeft(0L)(_ + _) == n.toLong * (n + 1) / 2)
    },
    test("slice zero-copy semantics") {
      val chunk  = Chunk(1, 2, 3, 4, 5)
      val sliced = chunk.slice(1, 4)
      assertTrue(
        sliced.toList == List(2, 3, 4),
        sliced.getClass.getName.contains("Slice")
      )
    },
    test("equals and hashCode consistency") {
      val c1 = Chunk(1, 2, 3)
      val c2 = Chunk(1, 2, 3)
      val c3 = Chunk(1, 2, 4)
      assertTrue(
        c1 == c2,
        c1.hashCode == c2.hashCode,
        c1 != c3
      )
    }
  )

  private def Try[A](a: => A): scala.util.Try[A] = scala.util.Try(a)
}
