package zio.blocks.chunk

import scala.reflect.ClassTag
import scala.collection.mutable.ArrayBuilder
import scala.util.hashing.MurmurHash3

sealed trait ChunkLike[+A]

/**
 * A `Chunk[A]` represents a finite, immutable sequence of elements of type `A`.
 *
 * Chunks are designed for high-performance scenarios, providing near-constant
 * time indexing and efficient concatenation. Unlike standard Scala collections,
 * `Chunk` is backed by specialized primitive arrays where possible to avoid
 * boxing and reduce memory overhead.
 *
 * Chunks also support zero-copy slicing and efficient transformation through
 * a fusion-friendly architecture.
 */
sealed abstract class Chunk[+A] extends ChunkLike[A] with Serializable { self =>

  // --- Abstract Methods ---

  /**
   * Retrieves the element at the specified index.
   * Throws an `IndexOutOfBoundsException` if the index is out of range.
   */
  def apply(index: Int): A

  /**
   * Returns an internal iterator over the elements of this chunk.
   * This iterator is optimized for allocation-free traversal in hot loops
   * and minimizes object creation compared to standard Scala iterators.
   */
  def chunkIterator: ChunkIterator[A]

  /**
   * Returns the number of elements in the chunk.
   */
  def length: Int

  // --- Core Methods ---

  /**
   * Returns the depth of this chunk tree. Single-array chunks have depth 0.
   */
  def depth: Int = 0

  /**
   * Returns whether this chunk is empty.
   */
  final def isEmpty: Boolean = length == 0

  /**
   * Returns `true` if the chunk is not empty, `false` otherwise.
   */
  final def isNotEmpty: Boolean = !isEmpty

  /**
   * Returns the first element of the chunk.
   * Throws an `IndexOutOfBoundsException` if the chunk is empty.
   */
  def head: A = apply(0)

  /**
   * Returns the first element of the chunk as an `Option`.
   */
  def headOption: Option[A] = if (isEmpty) None else Some(apply(0))

  /**
   * Returns the last element of the chunk as an `Option`.
   */
  def lastOption: Option[A] = if (isEmpty) None else Some(apply(length - 1))

  /**
   * Returns a standard Scala iterator over the elements of this chunk.
   * Note: This may involve an allocation for the wrapper. Use `chunkIterator`
   * in performance-critical sections.
   */
  final def iterator: Iterator[A] = new Iterator[A] {
    private[this] val iter = self.chunkIterator
    def hasNext: Boolean   = iter.hasNext
    def next(): A          = iter.next()
  }

  def foreach[U](f: A => U): Unit = {
    val iter = chunkIterator
    while (iter.hasNext) {
      f(iter.next())
    }
  }

  /**
   * Concatenates this chunk with the specified chunk.
   *
   * Concatenation is typically O(1) as it creates a tree-based representation.
   * If the tree depth exceeds a certain threshold, the chunk is automatically
   * materialized into a single array to maintain performance for indexing.
   */
  final def ++[A1 >: A](that: Chunk[A1]): Chunk[A1] =
    if (self.isEmpty) that
    else if (that.isEmpty) self
    else {
      val newDepth = Math.max(self.depth, that.depth) + 1
      if (newDepth > Chunk.MaxDepthBeforeMaterialize) {
        val arr  = new Array[AnyRef](self.length)
        val iter = self.chunkIterator
        var i    = 0
        while (iter.hasNext) {
          arr(i) = iter.next().asInstanceOf[AnyRef]
          i += 1
        }
        Chunk.fromArray(arr).concat(that).asInstanceOf[Chunk[A1]]
      } else {
        self.concat(that)
      }
    }

  protected def concat[A1 >: A](that: Chunk[A1]): Chunk[A1] =
    Chunk.Concat(self, that)

  /**
   * Returns a slice of this chunk from the specified `from` index (inclusive)
   * to the `until` index (exclusive).
   *
   * This operation is zero-copy and O(1).
   */
  final def slice(from: Int, until: Int): Chunk[A] = {
    val low  = Math.max(from, 0)
    val high = Math.min(until, length)
    val len  = Math.max(0, high - low)
    if (len == 0) Chunk.empty
    else if (low == 0 && high == length) self
    else Chunk.Slice(self, low, len)
  }

  def take(n: Int): Chunk[A] = slice(0, n)

  def drop(n: Int): Chunk[A] = slice(n, length)

  def splitAt(n: Int): (Chunk[A], Chunk[A]) = (take(n), drop(n))

  // --- Transformations ---

  /**
   * Returns a new chunk by applying the partial function to all elements
   * for which it is defined.
   */
  def collect[B: ClassTag](pf: PartialFunction[A, B]): Chunk[B] = {
    val builder = ChunkBuilder.make[B](length)
    val iter    = chunkIterator
    while (iter.hasNext) {
      val a = iter.next()
      if (pf.isDefinedAt(a)) builder.addOne(pf(a))
    }
    builder.result()
  }

  /**
   * Collects elements from the beginning of the chunk as long as the
   * partial function is defined for them.
   */
  def collectWhile[B: ClassTag](pf: PartialFunction[A, B]): Chunk[B] = {
    val builder = ChunkBuilder.make[B](length)
    val iter    = chunkIterator
    var loop    = true
    while (iter.hasNext && loop) {
      val a = iter.next()
      if (pf.isDefinedAt(a)) builder.addOne(pf(a))
      else loop = false
    }
    builder.result()
  }

  def dedupe: Chunk[A] =
    if (isEmpty) self
    else {
      val builder         = ChunkBuilder.make[AnyRef](length)
      var last: Option[A] = None
      foreach { a =>
        if (last.isEmpty || last.get != a) {
          builder.addOne(a.asInstanceOf[AnyRef])
          last = Some(a)
        }
      }
      builder.result().asInstanceOf[Chunk[A]]
    }

  def distinct: Chunk[A] = {
    val set = new scala.collection.mutable.HashSet[A]()
    filter(set.add)
  }

  def dropWhile(f: A => Boolean): Chunk[A] = {
    val iter     = chunkIterator
    var dropping = true
    var count    = 0
    while (iter.hasNext && dropping) {
      val a = iter.next()
      if (f(a)) count += 1
      else dropping = false
    }
    drop(count)
  }

  /**
   * Returns a new chunk containing only those elements that satisfy
   * the predicate.
   */
  def filter(f: A => Boolean): Chunk[A] = {
    val builder = ChunkBuilder.make[AnyRef](length)
    val iter    = chunkIterator
    while (iter.hasNext) {
      val a = iter.next()
      if (f(a)) builder.addOne(a.asInstanceOf[AnyRef])
    }
    builder.result().asInstanceOf[Chunk[A]]
  }

  /**
   * Returns a new chunk by applying a function to each element and
   * flattening the results.
   */
  def flatMap[B: ClassTag](f: A => Chunk[B]): Chunk[B] = {
    val builder = ChunkBuilder.make[B](length)
    val iter    = chunkIterator
    while (iter.hasNext) {
      f(iter.next()).foreach(builder.addOne)
    }
    builder.result()
  }

  def grouped(n: Int): Chunk[Chunk[A]] = {
    if (n <= 0) throw new IllegalArgumentException("n must be positive")
    val builder = ChunkBuilder.make[Chunk[A]](length / n + 1)
    var i       = 0
    while (i < length) {
      builder.addOne(slice(i, i + n))
      i += n
    }
    builder.result()
  }

  /**
   * Returns a new chunk by applying the specified function to each element.
   *
   * This operation will produce a specialized primitive chunk if the
   * transformation function returns a primitive type.
   */
  def map[B: ClassTag](f: A => B): Chunk[B] = {
    val builder = ChunkBuilder.make[B](length)
    val iter    = chunkIterator
    while (iter.hasNext) {
      builder.addOne(f(iter.next()))
    }
    builder.result()
  }

  def partition(f: A => Boolean): (Chunk[A], Chunk[A]) = {
    val left  = ChunkBuilder.make[AnyRef](length / 2)
    val right = ChunkBuilder.make[AnyRef](length / 2)
    val iter  = chunkIterator
    while (iter.hasNext) {
      val a = iter.next()
      if (f(a)) left.addOne(a.asInstanceOf[AnyRef]) else right.addOne(a.asInstanceOf[AnyRef])
    }
    (left.result().asInstanceOf[Chunk[A]], right.result().asInstanceOf[Chunk[A]])
  }

  def partitionMap[B: ClassTag, C: ClassTag](f: A => Either[B, C]): (Chunk[B], Chunk[C]) = {
    val left  = ChunkBuilder.make[B](length / 2)
    val right = ChunkBuilder.make[C](length / 2)
    val iter  = chunkIterator
    while (iter.hasNext) {
      f(iter.next()) match {
        case Left(b)  => left.addOne(b)
        case Right(c) => right.addOne(c)
      }
    }
    (left.result(), right.result())
  }

  /**
   * Returns a new chunk with the elements in reverse order.
   */
  def reverse: Chunk[A] =
    if (length <= 1) self
    else {
      val arr = new Array[AnyRef](length)
      var i   = length - 1
      var j   = 0
      while (i >= 0) {
        arr(j) = self(i).asInstanceOf[AnyRef]
        i -= 1
        j += 1
      }
      new AnyRefArray[A](arr).asInstanceOf[Chunk[A]]
    }

  def sliding(size: Int, step: Int = 1): Chunk[Chunk[A]] = {
    if (size <= 0 || step <= 0) throw new IllegalArgumentException("size and step must be positive")
    val builder = ChunkBuilder.make[Chunk[A]](length / step + 1)
    var i       = 0
    while (i < length) {
      builder.addOne(slice(i, i + size))
      if (i + size >= length) i = length
      else i += step
    }
    builder.result()
  }

  def sortBy[A1 >: A, B](f: A1 => B)(implicit ord: Ordering[B], tag: ClassTag[A1]): Chunk[A1] = {
    val array = toArray[A1]
    scala.util.Sorting.stableSort(array, (x: A1, y: A1) => ord.lt(f(x), f(y)))
    Chunk.fromArray(array)
  }

  def sorted[B >: A](implicit ord: Ordering[B], tag: ClassTag[B]): Chunk[B] = {
    val array = toArray[B]
    scala.util.Sorting.quickSort(array)
    Chunk.fromArray(array)
  }

  def sortWith[A1 >: A](lt: (A1, A1) => Boolean)(implicit tag: ClassTag[A1]): Chunk[A1] = {
    val array = toArray[A1]
    scala.util.Sorting.stableSort(array, lt)
    Chunk.fromArray(array)
  }

  def span(f: A => Boolean): (Chunk[A], Chunk[A]) = {
    val iter  = chunkIterator
    var count = 0
    var loop  = true
    while (iter.hasNext && loop) {
      if (f(iter.next())) count += 1
      else loop = false
    }
    splitAt(count)
  }

  def takeWhile(f: A => Boolean): Chunk[A] = {
    val builder = ChunkBuilder.make[AnyRef](length)
    val iter    = chunkIterator
    var loop    = true
    while (iter.hasNext && loop) {
      val a = iter.next()
      if (f(a)) builder.addOne(a.asInstanceOf[AnyRef]) else loop = false
    }
    builder.result().asInstanceOf[Chunk[A]]
  }

  // --- Folds ---

  /**
   * Folds over the elements of this chunk from left to right.
   */
  def foldLeft[S](s: S)(f: (S, A) => S): S = {
    var res  = s
    val iter = chunkIterator
    while (iter.hasNext) {
      res = f(res, iter.next())
    }
    res
  }

  /**
   * Folds over the elements of this chunk from right to left.
   */
  def foldRight[S](s: S)(f: (A, S) => S): S = {
    var res = s
    var i   = length - 1
    while (i >= 0) {
      res = f(self(i), res)
      i -= 1
    }
    res
  }

  def foldWhile[S](s: S)(p: S => Boolean)(f: (S, A) => S): S = {
    var res  = s
    val iter = chunkIterator
    while (iter.hasNext && p(res)) {
      res = f(res, iter.next())
    }
    res
  }

  def mapAccum[S, B: ClassTag](s: S)(f: (S, A) => (S, B)): (S, Chunk[B]) = {
    val builder = ChunkBuilder.make[B](length)
    var res     = s
    val iter    = chunkIterator
    while (iter.hasNext) {
      val tuple = f(res, iter.next())
      res = tuple._1
      builder.addOne(tuple._2)
    }
    (res, builder.result())
  }

  // --- Zips ---

  /**
   * Zips this chunk with another chunk, producing a chunk of pairs.
   * The length of the result is the minimum of the two chunks.
   */
  def zip[B](that: Chunk[B]): Chunk[(A, B)] =
    zipWith(that)((_, _))

  def zipAll[A1 >: A, B](that: Chunk[B], selfDefault: A1, thatDefault: B): Chunk[(A1, B)] = {
    val len     = Math.max(self.length, that.length)
    val builder = ChunkBuilder.make[(A1, B)](len)
    var i       = 0
    while (i < len) {
      val a = if (i < self.length) self(i) else selfDefault
      val b = if (i < that.length) that(i) else thatDefault
      builder.addOne((a, b))
      i += 1
    }
    builder.result()
  }

  /**
   * Zips this chunk with another chunk using the specified function.
   * The length of the result is the minimum of the two chunks.
   */
  def zipWith[B, C: ClassTag](that: Chunk[B])(f: (A, B) => C): Chunk[C] = {
    val len     = Math.min(self.length, that.length)
    val builder = ChunkBuilder.make[C](len)
    var i       = 0
    while (i < len) {
      builder.addOne(f(self(i), that(i)))
      i += 1
    }
    builder.result()
  }

  def zipWithIndex: Chunk[(A, Int)] = zipWithIndexFrom(0)

  def zipWithIndexFrom(n: Int): Chunk[(A, Int)] = {
    val builder = ChunkBuilder.make[(A, Int)](length)
    val iter    = chunkIterator
    var i       = n
    while (iter.hasNext) {
      builder.addOne((iter.next(), i))
      i += 1
    }
    builder.result()
  }

  // --- Conversions ---

  def asBase64String(implicit ev: A <:< Byte): String =
    // java.util.Base64 is not available on all platforms (JS/Native).
    // This should be implemented using a cross-platform library or manual logic.
    throw new UnsupportedOperationException("asBase64String is not implemented for cross-platform")

  def asString(implicit ev: A <:< Char): String = {
    val sb = new StringBuilder(length)
    foreach(a => sb.append(ev(a)))
    sb.toString()
  }

  def toArray[B >: A: ClassTag]: Array[B] = {
    val array = new Array[B](length)
    val iter  = chunkIterator
    var i     = 0
    while (iter.hasNext) {
      array(i) = iter.next()
      i += 1
    }
    array
  }

  def toBinaryString(implicit ev: A <:< Byte): String = {
    val sb = new StringBuilder(length * 8)
    foreach { b =>
      val s = Integer.toBinaryString(ev(b).toInt & 0xff)
      var i = s.length
      while (i < 8) {
        sb.append('0')
        i += 1
      }
      sb.append(s)
    }
    sb.toString()
  }

  def toList: List[A] = {
    val builder = List.newBuilder[A]
    foreach(builder.addOne)
    builder.result()
  }

  def toMap[K, V](implicit ev: A <:< (K, V)): Map[K, V] = {
    val builder = Map.newBuilder[K, V]
    foreach(a => builder.addOne(ev(a)))
    builder.result()
  }

  def toSet[B >: A]: Set[B] = {
    val builder = Set.newBuilder[B]
    foreach(builder.addOne)
    builder.result()
  }

  def toVector: Vector[A] = {
    val builder = Vector.newBuilder[A]
    foreach(builder.addOne)
    builder.result()
  }

  // --- Predicates ---

  def exists(p: A => Boolean): Boolean = {
    val iter  = chunkIterator
    var found = false
    while (iter.hasNext && !found) {
      if (p(iter.next())) found = true
    }
    found
  }

  def forall(p: A => Boolean): Boolean = {
    val iter = chunkIterator
    var all  = true
    while (iter.hasNext && all) {
      if (!p(iter.next())) all = false
    }
    all
  }

  def find(p: A => Boolean): Option[A] = {
    val iter = chunkIterator
    while (iter.hasNext) {
      val a = iter.next()
      if (p(a)) return Some(a)
    }
    None
  }

  def contains[B >: A](elem: B): Boolean = exists(_ == elem)

  def indexOf[B >: A](elem: B): Int = indexWhere(_ == elem)

  def indexWhere(p: A => Boolean): Int = {
    val iter = chunkIterator
    var i    = 0
    while (iter.hasNext) {
      if (p(iter.next())) return i
      i += 1
    }
    -1
  }

  def corresponds[B](that: Chunk[B])(p: (A, B) => Boolean): Boolean =
    if (this.length != that.length) false
    else {
      var i = 0
      while (i < length) {
        if (!p(this(i), that(i))) return false
        i += 1
      }
      true
    }

  def startsWith[B >: A](that: Chunk[B]): Boolean =
    if (that.length > this.length) false
    else {
      var i = 0
      while (i < that.length) {
        if (this(i) != that(i)) return false
        i += 1
      }
      true
    }

  def endsWith[B >: A](that: Chunk[B]): Boolean =
    if (that.length > this.length) false
    else {
      val offset = this.length - that.length
      var i      = 0
      while (i < that.length) {
        if (this(offset + i) != that(i)) return false
        i += 1
      }
      true
    }

  // --- Comparisons ---

  override def hashCode(): Int = {
    val iter = chunkIterator
    var h    = MurmurHash3.seqSeed
    while (iter.hasNext) {
      h = MurmurHash3.mix(h, iter.next().hashCode())
    }
    MurmurHash3.finalizeHash(h, length)
  }

  override def equals(that: Any): Boolean = that match {
    case that: Chunk[Any] @unchecked if this.length == that.length =>
      var i = 0
      while (i < length) {
        if (this(i) != that(i)) return false
        i += 1
      }
      true
    case _ => false
  }

  override def toString: String = {
    val sb    = new StringBuilder("Chunk(")
    val iter  = chunkIterator
    var first = true
    while (iter.hasNext) {
      if (!first) sb.append(", ")
      sb.append(iter.next())
      first = false
    }
    sb.append(")")
    sb.toString()
  }

}

sealed abstract class NonEmptyChunk[+A] extends ChunkLike[A] with Chunk[A]

object NonEmptyChunk {
  def fromChunk[A](chunk: Chunk[A]): Option[NonEmptyChunk[A]] =
    if (chunk.isEmpty) None else Some(chunk.asInstanceOf[NonEmptyChunk[A]])

  def fromIterable[A: ClassTag](a: A, as: Iterable[A]): NonEmptyChunk[A] =
    (Chunk.single(a) ++ Chunk.fromIterable(as)).asInstanceOf[NonEmptyChunk[A]]

  def single[A](a: A): NonEmptyChunk[A] =
    Chunk.single(a).asInstanceOf[NonEmptyChunk[A]]
}

object Chunk {

  /**
   * Reintegration Note: While this Chunk implementation follows ZIO's API,
   * it is optimized for the zio-blocks serialization layer. Some internal
   * representation details like `AppendN` and `PrependN` are specialized
   * for buffer recycling during decoding.
   */

  private[chunk] val BufferSize                = 64
  private[chunk] val MaxDepthBeforeMaterialize = 128
  private[chunk] val UpdateBufferSize          = 256

  /**
   * Creates a chunk with the specified elements.
   */
  def apply[A: ClassTag](as: A*): Chunk[A] = fromIterable(as)

  /**
   * Returns an empty chunk.
   */
  def empty[A]: Chunk[A] = Empty

  /**
   * Creates a chunk with a single element.
   */
  def single[A](a: A): Chunk[A] = Singleton(a)

  /**
   * An alias for `single`.
   */
  def succeed[A](a: A): Chunk[A] = Singleton(a)

  /**
   * Creates a chunk from an `Iterable`.
   */
  def fromIterable[A: ClassTag](it: Iterable[A]): Chunk[A] =
    if (it.isEmpty) empty
    else {
      val builder = ChunkBuilder.make[A](it.size)
      it.foreach(builder.addOne)
      builder.result()
    }

  /**
   * Creates a chunk from an `Iterator`.
   */
  def fromIterator[A: ClassTag](it: Iterator[A]): Chunk[A] =
    if (!it.hasNext) empty
    else {
      val builder = ChunkBuilder.make[A](BufferSize)
      while (it.hasNext) builder.addOne(it.next())
      builder.result()
    }

  /**
   * Creates a chunk of the specified length where every element is the
   * result of evaluating the specified expression.
   */
  def fill[A: ClassTag](n: Int)(a: => A): Chunk[A] =
    if (n <= 0) empty
    else {
      val builder = ChunkBuilder.make[A](n)
      var i       = 0
      while (i < n) {
        builder.addOne(a)
        i += 1
      }
      builder.result()
    }

  /**
   * Returns a chunk of the specified length where elements are generated
   * by repeatedly applying the function to the initial value.
   */
  def iterate[A: ClassTag](initial: A, n: Int)(f: A => A): Chunk[A] =
    if (n <= 0) empty
    else {
      val builder = ChunkBuilder.make[A](n)
      var cur     = initial
      var i       = 0
      while (i < n) {
        builder.addOne(cur)
        cur = f(cur)
        i += 1
      }
      builder.result()
    }

  /**
   * Returns a chunk by unfolding a state until the function returns `None`.
   */
  def unfold[S, A: ClassTag](s: S)(f: S => Option[(A, S)]): Chunk[A] = {
    val builder = ChunkBuilder.make[A]()
    var cur     = s
    var loop    = true
    while (loop) {
      f(cur) match {
        case Some((a, nextS)) =>
          builder.addOne(a)
          cur = nextS
        case None =>
          loop = false
      }
    }
    builder.result()
  }

  /**
   * Creates a chunk from an array.
   *
   * This method will wrap the array in a specialized `Chunk` implementation
   * based on the array's component type (e.g., `Int`, `Byte`, `Double`).
   */
  def fromArray[A: ClassTag](array: Array[A]): Chunk[A] =
    if (array.length == 0) empty
    else if (array.length == 1) Singleton(array(0))
    else {
      val tag = implicitly[ClassTag[A]]
      if (Tags.isByte(tag)) new ByteArray(array.asInstanceOf[Array[Byte]]).asInstanceOf[Chunk[A]]
      else if (Tags.isChar(tag)) new CharArray(array.asInstanceOf[Array[Char]]).asInstanceOf[Chunk[A]]
      else if (Tags.isShort(tag)) new ShortArray(array.asInstanceOf[Array[Short]]).asInstanceOf[Chunk[A]]
      else if (Tags.isInt(tag)) new IntArray(array.asInstanceOf[Array[Int]]).asInstanceOf[Chunk[A]]
      else if (Tags.isLong(tag)) new LongArray(array.asInstanceOf[Array[Long]]).asInstanceOf[Chunk[A]]
      else if (Tags.isFloat(tag)) new FloatArray(array.asInstanceOf[Array[Float]]).asInstanceOf[Chunk[A]]
      else if (Tags.isDouble(tag)) new DoubleArray(array.asInstanceOf[Array[Double]]).asInstanceOf[Chunk[A]]
      else if (Tags.isBoolean(tag)) new BooleanArray(array.asInstanceOf[Array[Boolean]]).asInstanceOf[Chunk[A]]
      else new AnyRefArray[A](array.asInstanceOf[Array[AnyRef]])
    }

  private[chunk] final case class Concat[A](left: Chunk[A], right: Chunk[A]) extends Chunk[A] {
    val length: Int         = left.length + right.length
    override val depth: Int = Math.max(left.depth, right.depth) + 1

    def apply(index: Int): A =
      if (index < left.length) left(index) else right(index - left.length)

    def chunkIterator: ChunkIterator[A] = new ChunkIterator[A] {
      private[this] var currIter = left.chunkIterator
      private[this] var onLeft   = true
      def hasNext: Boolean       = currIter.hasNext || (onLeft && right.isNotEmpty)
      def next(): A              = {
        if (!currIter.hasNext && onLeft) {
          onLeft = false
          currIter = right.chunkIterator
        }
        currIter.next()
      }
    }
  }

  private[chunk] final case class Slice[A](chunk: Chunk[A], offset: Int, length: Int) extends Chunk[A] {
    override def depth: Int = chunk.depth

    def apply(index: Int): A = {
      if (index < 0 || index >= length) throw new IndexOutOfBoundsException(index.toString)
      chunk(index + offset)
    }

    def chunkIterator: ChunkIterator[A] = new ChunkIterator[A] {
      private[this] var i  = 0
      def hasNext: Boolean = i < length
      def next(): A        = {
        if (!hasNext) throw new NoSuchElementException()
        val a = chunk(i + offset)
        i += 1
        a
      }
    }

    override def toArray[B >: A: ClassTag]: Array[B] = {
      val target = new Array[B](length)
      val tag    = implicitly[ClassTag[B]]
      if (Tags.isAnyRef(tag)) {
        chunk match {
          case arr: AnyRefArray[_] =>
            System.arraycopy(arr.array, offset, target, 0, length)
          case b: ByteArray if Tags.isByte(tag) =>
            System.arraycopy(b.array, offset, target, 0, length)
          case _ =>
            copyToArray(target)
        }
      } else {
        copyToArray(target)
      }
      target
    }

    private def copyToArray[B >: A](target: Array[B]): Unit = {
      var i = 0
      while (i < length) {
        target(i) = chunk(i + offset)
        i += 1
      }
    }
  }

  private[chunk] final class AppendN[A](
    private[chunk] val buffer: Array[AnyRef],
    private[chunk] val isShared: Boolean,
    val length: Int
  ) extends Chunk[A] {
    def apply(index: Int): A = {
      if (index < 0 || index >= length) throw new IndexOutOfBoundsException(index.toString)
      buffer(index).asInstanceOf[A]
    }

    override protected def concat[A1 >: A](that: Chunk[A1]): Chunk[A1] =
      if (length < buffer.length && !isShared) {
        that match {
          case Singleton(v) =>
            buffer(length) = v.asInstanceOf[AnyRef]
            new AppendN(buffer, isShared, length + 1)
          case _ => super.concat(that)
        }
      } else super.concat(that)

    def chunkIterator: ChunkIterator[A] = new ChunkIterator[A] {
      private[this] var i  = 0
      def hasNext: Boolean = i < length
      def next(): A        = {
        if (!hasNext) throw new NoSuchElementException()
        val a = buffer(i).asInstanceOf[A]
        i += 1
        a
      }
    }

    override def toArray[B >: A: ClassTag]: Array[B] = {
      val target = new Array[B](length)
      System.arraycopy(buffer, 0, target, 0, length)
      target
    }
  }

  private[chunk] final class PrependN[A](
    private[chunk] val buffer: Array[AnyRef],
    private[chunk] val isShared: Boolean,
    private[chunk] val startIndex: Int,
    val length: Int
  ) extends Chunk[A] {
    def apply(index: Int): A = {
      if (index < 0 || index >= length) throw new IndexOutOfBoundsException(index.toString)
      buffer(startIndex + index).asInstanceOf[A]
    }

    override protected def concat[A1 >: A](that: Chunk[A1]): Chunk[A1] = {
      val selfChunk = this.asInstanceOf[Chunk[A1]]
      if (startIndex > 0 && !isShared) {
        selfChunk match {
          case _ if that.length == 1 =>
            val v        = that(0)
            val newStart = startIndex - 1
            buffer(newStart) = v.asInstanceOf[AnyRef]
            new PrependN(buffer, isShared, newStart, length + 1).asInstanceOf[Chunk[A1]]
          case _ => super.concat(that)
        }
      } else super.concat(that)
    }

    def chunkIterator: ChunkIterator[A] = new ChunkIterator[A] {
      private[this] var i  = 0
      def hasNext: Boolean = i < length
      def next(): A        = {
        if (!hasNext) throw new NoSuchElementException()
        val a = buffer(startIndex + i).asInstanceOf[A]
        i += 1
        a
      }
    }

    override def toArray[B >: A: ClassTag]: Array[B] = {
      val target = new Array[B](length)
      System.arraycopy(buffer, startIndex, target, 0, length)
      target
    }
  }

  private[chunk] final case class Update[A](chunk: Chunk[A], index: Int, value: A) extends Chunk[A] {
    override def depth: Int = chunk.depth + 1
    def length: Int         = chunk.length
    def apply(i: Int): A    = {
      if (i < 0 || i >= length) throw new IndexOutOfBoundsException(i.toString)
      if (i == index) value else chunk(i)
    }
    def chunkIterator: ChunkIterator[A] = new ChunkIterator[A] {
      private[this] var i  = 0
      def hasNext: Boolean = i < length
      def next(): A        = {
        if (!hasNext) throw new NoSuchElementException()
        val a = if (i == index) value else chunk(i)
        i += 1
        a
      }
    }
  }

  private[chunk] case object Empty extends Chunk[Nothing] {
    def length: Int                                               = 0
    def apply(index: Int): Nothing                                = throw new IndexOutOfBoundsException(index.toString)
    override def foreach[U](f: Nothing => U): Unit                = ()
    override def toArray[B >: Nothing: ClassTag]: Array[B]        = Array.empty[B]
    override def filter(f: Nothing => Boolean): Chunk[Nothing]    = this
    override def map[B: ClassTag](f: Nothing => B): Chunk[B]      = this
    override def takeWhile(f: Nothing => Boolean): Chunk[Nothing] = this
    override def dropWhile(f: Nothing => Boolean): Chunk[Nothing] = this
    def chunkIterator: ChunkIterator[Nothing]                     = new ChunkIterator[Nothing] {
      def hasNext: Boolean = false
      def next(): Nothing  = throw new NoSuchElementException("next on empty iterator")
    }
  }

  private[chunk] final case class Singleton[A](value: A) extends Chunk[A] {
    def length: Int                                  = 1
    def apply(index: Int): A                         = if (index == 0) value else throw new IndexOutOfBoundsException(index.toString)
    override def foreach[U](f: A => U): Unit         = f(value)
    override def toArray[B >: A: ClassTag]: Array[B] = {
      val arr = new Array[B](1)
      arr(0) = value
      arr
    }
    def chunkIterator: ChunkIterator[A] = new ChunkIterator[A] {
      private[this] var consumed = false
      def hasNext: Boolean       = !consumed
      def next(): A              = if (!consumed) { consumed = true; value }
      else throw new NoSuchElementException()
    }
  }

  private[chunk] final class AnyRefArray[A](private[chunk] val array: Array[AnyRef]) extends Chunk[A] {
    def length: Int                          = array.length
    def apply(index: Int): A                 = array(index).asInstanceOf[A]
    override def foreach[U](f: A => U): Unit = {
      var i = 0
      while (i < array.length) {
        f(array(i).asInstanceOf[A])
        i += 1
      }
    }
    override def filter(f: A => Boolean): Chunk[A] = {
      val builder = ChunkBuilder.make[AnyRef](length)
      var i       = 0
      while (i < array.length) {
        val a = array(i).asInstanceOf[A]
        if (f(a)) builder.addOne(a.asInstanceOf[AnyRef])
        i += 1
      }
      builder.result().asInstanceOf[Chunk[A]]
    }
    override def map[B: ClassTag](f: A => B): Chunk[B] = {
      val builder = ChunkBuilder.make[B](length)
      var i       = 0
      while (i < array.length) {
        builder.addOne(f(array(i).asInstanceOf[A]))
        i += 1
      }
      builder.result()
    }
    override def takeWhile(f: A => Boolean): Chunk[A] = {
      var i = 0
      while (i < array.length && f(array(i).asInstanceOf[A])) {
        i += 1
      }
      take(i)
    }
    override def dropWhile(f: A => Boolean): Chunk[A] = {
      var i = 0
      while (i < array.length && f(array(i).asInstanceOf[A])) {
        i += 1
      }
      drop(i)
    }
    override def foldLeft[S](s: S)(f: (S, A) => S): S = {
      var res = s
      var i   = 0
      while (i < array.length) {
        res = f(res, array(i).asInstanceOf[A])
        i += 1
      }
      res
    }
    override def toArray[B >: A: ClassTag]: Array[B] = {
      val target = new Array[B](length)
      val tag    = implicitly[ClassTag[B]]
      if (tag.runtimeClass.isPrimitive) {
        var i = 0
        while (i < length) {
          target(i) = array(i).asInstanceOf[B]
          i += 1
        }
      } else {
        System.arraycopy(array, 0, target, 0, length)
      }
      target
    }
    def chunkIterator: ChunkIterator[A] = new ChunkIterator[A] {
      private[this] var i  = 0
      def hasNext: Boolean = i < array.length
      def next(): A        = {
        val a = array(i).asInstanceOf[A]
        i += 1
        a
      }
    }
  }

  private[chunk] final class ByteArray(private[chunk] val array: Array[Byte]) extends Chunk[Byte] {
    def length: Int                             = array.length
    def apply(index: Int): Byte                 = array(index)
    override def foreach[U](f: Byte => U): Unit = {
      var i = 0
      while (i < array.length) { f(array(i)); i += 1 }
    }
    override def filter(f: Byte => Boolean): Chunk[Byte] = {
      val builder = new ChunkBuilder.ByteChunkBuilder(length)
      var i       = 0
      while (i < array.length) {
        val a = array(i)
        if (f(a)) builder.addOne(a)
        i += 1
      }
      builder.result()
    }
    override def map[B: ClassTag](f: Byte => B): Chunk[B] = {
      val builder = ChunkBuilder.make[B](length)
      var i       = 0
      while (i < array.length) {
        builder.addOne(f(array(i)))
        i += 1
      }
      builder.result()
    }
    override def takeWhile(f: Byte => Boolean): Chunk[Byte] = {
      var i = 0
      while (i < array.length && f(array(i))) {
        i += 1
      }
      take(i)
    }
    override def dropWhile(f: Byte => Boolean): Chunk[Byte] = {
      var i = 0
      while (i < array.length && f(array(i))) {
        i += 1
      }
      drop(i)
    }
    override def foldLeft[S](s: S)(f: (S, Byte) => S): S = {
      var res = s
      var i   = 0
      while (i < array.length) {
        res = f(res, array(i))
        i += 1
      }
      res
    }
    override def toArray[B >: Byte: ClassTag]: Array[B] =
      if (Tags.isByte[B]) array.asInstanceOf[Array[B]]
      else {
        val target = new Array[B](length)
        var i      = 0
        while (i < length) { target(i) = array(i).asInstanceOf[B]; i += 1 }
        target
      }
    def chunkIterator: ChunkIterator[Byte] = new ChunkIterator[Byte] {
      private[this] var i  = 0
      def hasNext: Boolean = i < array.length
      def next(): Byte     = { val a = array(i); i += 1; a }
    }
  }

  private[chunk] final class CharArray(private[chunk] val array: Array[Char]) extends Chunk[Char] {
    def length: Int                             = array.length
    def apply(index: Int): Char                 = array(index)
    override def foreach[U](f: Char => U): Unit = {
      var i = 0
      while (i < array.length) { f(array(i)); i += 1 }
    }
    override def filter(f: Char => Boolean): Chunk[Char] = {
      val builder = new ChunkBuilder.CharChunkBuilder(length)
      var i       = 0
      while (i < array.length) {
        val a = array(i)
        if (f(a)) builder.addOne(a)
        i += 1
      }
      builder.result()
    }
    override def map[B: ClassTag](f: Char => B): Chunk[B] = {
      val builder = ChunkBuilder.make[B](length)
      var i       = 0
      while (i < array.length) {
        builder.addOne(f(array(i)))
        i += 1
      }
      builder.result()
    }
    override def takeWhile(f: Char => Boolean): Chunk[Char] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      take(i)
    }
    override def dropWhile(f: Char => Boolean): Chunk[Char] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      drop(i)
    }
    override def foldLeft[S](s: S)(f: (S, Char) => S): S = {
      var res = s
      var i   = 0
      while (i < array.length) { res = f(res, array(i)); i += 1 }
      res
    }
    override def foldRight[S](s: S)(f: (Char, S) => S): S = {
      var res = s
      var i   = array.length - 1
      while (i >= 0) { res = f(array(i), res); i -= 1 }
      res
    }

    override def toArray[B >: Char: ClassTag]: Array[B] =
      if (Tags.isChar[B]) array.asInstanceOf[Array[B]]
      else {
        val target = new Array[B](length)
        var i      = 0
        while (i < length) { target(i) = array(i).asInstanceOf[B]; i += 1 }
        target
      }
    def chunkIterator: ChunkIterator[Char] = new ChunkIterator[Char] {
      private[this] var i  = 0
      def hasNext: Boolean = i < array.length
      def next(): Char     = { val a = array(i); i += 1; a }
    }
  }

  private[chunk] final class ShortArray(private[chunk] val array: Array[Short]) extends Chunk[Short] {
    def length: Int                              = array.length
    def apply(index: Int): Short                 = array(index)
    override def foreach[U](f: Short => U): Unit = {
      var i = 0
      while (i < array.length) { f(array(i)); i += 1 }
    }
    override def filter(f: Short => Boolean): Chunk[Short] = {
      val builder = new ChunkBuilder.ShortChunkBuilder(length)
      var i       = 0
      while (i < array.length) {
        val a = array(i)
        if (f(a)) builder.addOne(a)
        i += 1
      }
      builder.result()
    }
    override def map[B: ClassTag](f: Short => B): Chunk[B] = {
      val builder = ChunkBuilder.make[B](length)
      var i       = 0
      while (i < array.length) {
        builder.addOne(f(array(i)))
        i += 1
      }
      builder.result()
    }
    override def takeWhile(f: Short => Boolean): Chunk[Short] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      take(i)
    }
    override def dropWhile(f: Short => Boolean): Chunk[Short] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      drop(i)
    }
    override def foldLeft[S](s: S)(f: (S, Short) => S): S = {
      var res = s
      var i   = 0
      while (i < array.length) { res = f(res, array(i)); i += 1 }
      res
    }

    override def foldRight[S](s: S)(f: (Short, S) => S): S = {
      var res = s
      var i   = array.length - 1
      while (i >= 0) { res = f(array(i), res); i -= 1 }
      res
    }
    override def toArray[B >: Short: ClassTag]: Array[B] =
      if (Tags.isShort[B]) array.asInstanceOf[Array[B]]
      else {
        val target = new Array[B](length)
        var i      = 0
        while (i < length) { target(i) = array(i).asInstanceOf[B]; i += 1 }
        target
      }
    def chunkIterator: ChunkIterator[Short] = new ChunkIterator[Short] {
      private[this] var i  = 0
      def hasNext: Boolean = i < array.length
      def next(): Short    = { val a = array(i); i += 1; a }
    }
  }

  private[chunk] final class IntArray(private[chunk] val array: Array[Int]) extends Chunk[Int] {
    def length: Int                            = array.length
    def apply(index: Int): Int                 = array(index)
    override def foreach[U](f: Int => U): Unit = {
      var i = 0
      while (i < array.length) { f(array(i)); i += 1 }
    }
    override def filter(f: Int => Boolean): Chunk[Int] = {
      val builder = new ChunkBuilder.IntChunkBuilder(length)
      var i       = 0
      while (i < array.length) {
        val a = array(i)
        if (f(a)) builder.addOne(a)
        i += 1
      }
      builder.result()
    }
    override def map[B: ClassTag](f: Int => B): Chunk[B] = {
      val builder = ChunkBuilder.make[B](length)
      var i       = 0
      while (i < array.length) {
        builder.addOne(f(array(i)))
        i += 1
      }
      builder.result()
    }
    override def takeWhile(f: Int => Boolean): Chunk[Int] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      take(i)
    }
    override def dropWhile(f: Int => Boolean): Chunk[Int] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      drop(i)
    }
    override def foldLeft[S](s: S)(f: (S, Int) => S): S = {
      var res = s
      var i   = 0
      while (i < array.length) { res = f(res, array(i)); i += 1 }
      res
    }

    override def foldRight[S](s: S)(f: (Int, S) => S): S = {
      var res = s
      var i   = array.length - 1
      while (i >= 0) { res = f(array(i), res); i -= 1 }
      res
    }
    override def toArray[B >: Int: ClassTag]: Array[B] =
      if (Tags.isInt[B]) array.asInstanceOf[Array[B]]
      else {
        val target = new Array[B](length)
        var i      = 0
        while (i < length) { target(i) = array(i).asInstanceOf[B]; i += 1 }
        target
      }
    def chunkIterator: ChunkIterator[Int] = new ChunkIterator[Int] {
      private[this] var i  = 0
      def hasNext: Boolean = i < array.length
      def next(): Int      = { val a = array(i); i += 1; a }
    }
  }

  private[chunk] final class LongArray(private[chunk] val array: Array[Long]) extends Chunk[Long] {
    def length: Int                             = array.length
    def apply(index: Int): Long                 = array(index)
    override def foreach[U](f: Long => U): Unit = {
      var i = 0
      while (i < array.length) { f(array(i)); i += 1 }
    }
    override def filter(f: Long => Boolean): Chunk[Long] = {
      val builder = new ChunkBuilder.LongChunkBuilder(length)
      var i       = 0
      while (i < array.length) {
        val a = array(i)
        if (f(a)) builder.addOne(a)
        i += 1
      }
      builder.result()
    }
    override def map[B: ClassTag](f: Long => B): Chunk[B] = {
      val builder = ChunkBuilder.make[B](length)
      var i       = 0
      while (i < array.length) {
        builder.addOne(f(array(i)))
        i += 1
      }
      builder.result()
    }
    override def takeWhile(f: Long => Boolean): Chunk[Long] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      take(i)
    }
    override def dropWhile(f: Long => Boolean): Chunk[Long] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      drop(i)
    }
    override def foldLeft[S](s: S)(f: (S, Long) => S): S = {
      var res = s
      var i   = 0
      while (i < array.length) { res = f(res, array(i)); i += 1 }
      res
    }

    override def foldRight[S](s: S)(f: (Long, S) => S): S = {
      var res = s
      var i   = array.length - 1
      while (i >= 0) { res = f(array(i), res); i -= 1 }
      res
    }
    override def toArray[B >: Long: ClassTag]: Array[B] =
      if (Tags.isLong[B]) array.asInstanceOf[Array[B]]
      else {
        val target = new Array[B](length)
        var i      = 0
        while (i < length) { target(i) = array(i).asInstanceOf[B]; i += 1 }
        target
      }
    def chunkIterator: ChunkIterator[Long] = new ChunkIterator[Long] {
      private[this] var i  = 0
      def hasNext: Boolean = i < array.length
      def next(): Long     = { val a = array(i); i += 1; a }
    }
  }

  private[chunk] final class FloatArray(private[chunk] val array: Array[Float]) extends Chunk[Float] {
    def length: Int                              = array.length
    def apply(index: Int): Float                 = array(index)
    override def foreach[U](f: Float => U): Unit = {
      var i = 0
      while (i < array.length) { f(array(i)); i += 1 }
    }
    override def filter(f: Float => Boolean): Chunk[Float] = {
      val builder = new ChunkBuilder.FloatChunkBuilder(length)
      var i       = 0
      while (i < array.length) {
        val a = array(i)
        if (f(a)) builder.addOne(a)
        i += 1
      }
      builder.result()
    }
    override def map[B: ClassTag](f: Float => B): Chunk[B] = {
      val builder = ChunkBuilder.make[B](length)
      var i       = 0
      while (i < array.length) {
        builder.addOne(f(array(i)))
        i += 1
      }
      builder.result()
    }
    override def takeWhile(f: Float => Boolean): Chunk[Float] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      take(i)
    }
    override def dropWhile(f: Float => Boolean): Chunk[Float] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      drop(i)
    }
    override def foldLeft[S](s: S)(f: (S, Float) => S): S = {
      var res = s
      var i   = 0
      while (i < array.length) { res = f(res, array(i)); i += 1 }
      res
    }

    override def foldRight[S](s: S)(f: (Float, S) => S): S = {
      var res = s
      var i   = array.length - 1
      while (i >= 0) { res = f(array(i), res); i -= 1 }
      res
    }
    override def toArray[B >: Float: ClassTag]: Array[B] =
      if (Tags.isFloat[B]) array.asInstanceOf[Array[B]]
      else {
        val target = new Array[B](length)
        var i      = 0
        while (i < length) { target(i) = array(i).asInstanceOf[B]; i += 1 }
        target
      }
    def chunkIterator: ChunkIterator[Float] = new ChunkIterator[Float] {
      private[this] var i  = 0
      def hasNext: Boolean = i < array.length
      def next(): Float    = { val a = array(i); i += 1; a }
    }
  }

  private[chunk] final class DoubleArray(private[chunk] val array: Array[Double]) extends Chunk[Double] {
    def length: Int                               = array.length
    def apply(index: Int): Double                 = array(index)
    override def foreach[U](f: Double => U): Unit = {
      var i = 0
      while (i < array.length) { f(array(i)); i += 1 }
    }
    override def filter(f: Double => Boolean): Chunk[Double] = {
      val builder = new ChunkBuilder.DoubleChunkBuilder(length)
      var i       = 0
      while (i < array.length) {
        val a = array(i)
        if (f(a)) builder.addOne(a)
        i += 1
      }
      builder.result()
    }
    override def map[B: ClassTag](f: Double => B): Chunk[B] = {
      val builder = ChunkBuilder.make[B](length)
      var i       = 0
      while (i < array.length) {
        builder.addOne(f(array(i)))
        i += 1
      }
      builder.result()
    }
    override def takeWhile(f: Double => Boolean): Chunk[Double] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      take(i)
    }
    override def dropWhile(f: Double => Boolean): Chunk[Double] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      drop(i)
    }
    override def foldLeft[S](s: S)(f: (S, Double) => S): S = {
      var res = s
      var i   = 0
      while (i < array.length) { res = f(res, array(i)); i += 1 }
      res
    }

    override def foldRight[S](s: S)(f: (Double, S) => S): S = {
      var res = s
      var i   = array.length - 1
      while (i >= 0) { res = f(array(i), res); i -= 1 }
      res
    }
    override def toArray[B >: Double: ClassTag]: Array[B] =
      if (Tags.isDouble[B]) array.asInstanceOf[Array[B]]
      else {
        val target = new Array[B](length)
        var i      = 0
        while (i < length) { target(i) = array(i).asInstanceOf[B]; i += 1 }
        target
      }
    def chunkIterator: ChunkIterator[Double] = new ChunkIterator[Double] {
      private[this] var i  = 0
      def hasNext: Boolean = i < array.length
      def next(): Double   = { val a = array(i); i += 1; a }
    }
  }

  private[chunk] final class BooleanArray(private[chunk] val array: Array[Boolean]) extends Chunk[Boolean] {
    def length: Int                                = array.length
    def apply(index: Int): Boolean                 = array(index)
    override def foreach[U](f: Boolean => U): Unit = {
      var i = 0
      while (i < array.length) { f(array(i)); i += 1 }
    }
    override def filter(f: Boolean => Boolean): Chunk[Boolean] = {
      val builder = new ChunkBuilder.BooleanChunkBuilder(length)
      var i       = 0
      while (i < array.length) {
        val a = array(i)
        if (f(a)) builder.addOne(a)
        i += 1
      }
      builder.result()
    }
    override def map[B: ClassTag](f: Boolean => B): Chunk[B] = {
      val builder = ChunkBuilder.make[B](length)
      var i       = 0
      while (i < array.length) {
        builder.addOne(f(array(i)))
        i += 1
      }
      builder.result()
    }
    override def takeWhile(f: Boolean => Boolean): Chunk[Boolean] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      take(i)
    }
    override def dropWhile(f: Boolean => Boolean): Chunk[Boolean] = {
      var i = 0
      while (i < array.length && f(array(i))) { i += 1 }
      drop(i)
    }
    override def foldLeft[S](s: S)(f: (S, Boolean) => S): S = {
      var res = s
      var i   = 0
      while (i < array.length) { res = f(res, array(i)); i += 1 }
      res
    }

    override def foldRight[S](s: S)(f: (Boolean, S) => S): S = {
      var res = s
      var i   = array.length - 1
      while (i >= 0) { res = f(array(i), res); i -= 1 }
      res
    }
    override def toArray[B >: Boolean: ClassTag]: Array[B] =
      if (Tags.isBoolean[B]) array.asInstanceOf[Array[B]]
      else {
        val target = new Array[B](length)
        var i      = 0
        while (i < length) { target(i) = array(i).asInstanceOf[B]; i += 1 }
        target
      }
    def chunkIterator: ChunkIterator[Boolean] = new ChunkIterator[Boolean] {
      private[this] var i  = 0
      def hasNext: Boolean = i < array.length
      def next(): Boolean  = { val a = array(i); i += 1; a }
    }
  }

  private[chunk] object Tags {
    def isByte[A](implicit tag: ClassTag[A]): Boolean    = tag == ClassTag.Byte
    def isShort[A](implicit tag: ClassTag[A]): Boolean   = tag == ClassTag.Short
    def isInt[A](implicit tag: ClassTag[A]): Boolean     = tag == ClassTag.Int
    def isLong[A](implicit tag: ClassTag[A]): Boolean    = tag == ClassTag.Long
    def isFloat[A](implicit tag: ClassTag[A]): Boolean   = tag == ClassTag.Float
    def isDouble[A](implicit tag: ClassTag[A]): Boolean  = tag == ClassTag.Double
    def isBoolean[A](implicit tag: ClassTag[A]): Boolean = tag == ClassTag.Boolean
    def isChar[A](implicit tag: ClassTag[A]): Boolean    = tag == ClassTag.Char
    def isAnyRef[A](implicit tag: ClassTag[A]): Boolean  = !tag.runtimeClass.isPrimitive
  }

}

/**
 * A specialized iterator for chunks that allows for allocation-free traversal.
 * Unlike `java.util.Iterator`, this trait is designed to be implemented by
 * internal Chunk structures to avoid the overhead of boxing and object creation
 * during iteration.
 */
sealed trait ChunkIterator[+A] {
  def hasNext: Boolean
  def next(): A
}

/**
 * A builder for creating chunks.
 *
 * Builders are stateful and not thread-safe. They are designed to be used
 * in a single-threaded context to incrementally build a chunk. Usage:
 *
 * {{{
 * val builder = ChunkBuilder.make[Int]()
 * builder.addOne(1)
 * builder.addOne(2)
 * val chunk = builder.result()
 * }}}
 */
trait ChunkBuilder[A] {
  /**
   * Adds an element to the builder.
   */
  def addOne(a: A): this.type

  /**
   * Returns a chunk containing all elements added to the builder.
   * The builder should not be used after this method is called.
   */
  def result(): Chunk[A]
}

object ChunkBuilder {
  /**
   * Creates a new `ChunkBuilder` for the specified type.
   *
   * This will return a specialized primitive builder if `A` is a primitive type.
   */
  def make[A: ClassTag](initialCapacity: Int = Chunk.BufferSize): ChunkBuilder[A] = {
    val tag     = implicitly[ClassTag[A]]
    val builder =
      if (Chunk.Tags.isByte(tag)) new ByteChunkBuilder(initialCapacity)
      else if (Chunk.Tags.isShort(tag)) new ShortChunkBuilder(initialCapacity)
      else if (Chunk.Tags.isInt(tag)) new IntChunkBuilder(initialCapacity)
      else if (Chunk.Tags.isLong(tag)) new LongChunkBuilder(initialCapacity)
      else if (Chunk.Tags.isFloat(tag)) new FloatChunkBuilder(initialCapacity)
      else if (Chunk.Tags.isDouble(tag)) new DoubleChunkBuilder(initialCapacity)
      else if (Chunk.Tags.isBoolean(tag)) new BooleanChunkBuilder(initialCapacity)
      else if (Chunk.Tags.isChar(tag)) new CharChunkBuilder(initialCapacity)
      else new GenericChunkBuilder[A](initialCapacity)

    builder.asInstanceOf[ChunkBuilder[A]]
  }

  private[chunk] final class GenericChunkBuilder[A: ClassTag](initialCapacity: Int) extends ChunkBuilder[A] {
    private[this] val builder   = ArrayBuilder.make[A]
    def addOne(a: A): this.type = { builder += a; this }
    def result(): Chunk[A]      = {
      val arr = builder.result()
      if (arr.length == 0) Chunk.empty
      else if (arr.length == 1) Chunk.Singleton(arr(0))
      else new Chunk.AnyRefArray[A](arr.asInstanceOf[Array[AnyRef]])
    }
  }

  private[chunk] final class ByteChunkBuilder(initialCapacity: Int) extends ChunkBuilder[Byte] {
    private[this] val builder      = ArrayBuilder.make[Byte]
    def addOne(a: Byte): this.type = { builder += a; this }
    def result(): Chunk[Byte]      = {
      val arr = builder.result()
      if (arr.length == 0) Chunk.empty
      else if (arr.length == 1) Chunk.Singleton(arr(0))
      else new Chunk.ByteArray(arr)
    }
  }

  private[chunk] final class ShortChunkBuilder(initialCapacity: Int) extends ChunkBuilder[Short] {
    private[this] val builder       = ArrayBuilder.make[Short]
    def addOne(a: Short): this.type = { builder += a; this }
    def result(): Chunk[Short]      = {
      val arr = builder.result()
      if (arr.length == 0) Chunk.empty
      else if (arr.length == 1) Chunk.Singleton(arr(0))
      else new Chunk.ShortArray(arr)
    }
  }

  private[chunk] final class IntChunkBuilder(initialCapacity: Int) extends ChunkBuilder[Int] {
    private[this] val builder     = ArrayBuilder.make[Int]
    def addOne(a: Int): this.type = { builder += a; this }
    def result(): Chunk[Int]      = {
      val arr = builder.result()
      if (arr.length == 0) Chunk.empty
      else if (arr.length == 1) Chunk.Singleton(arr(0))
      else new Chunk.IntArray(arr)
    }
  }

  private[chunk] final class LongChunkBuilder(initialCapacity: Int) extends ChunkBuilder[Long] {
    private[this] val builder      = ArrayBuilder.make[Long]
    def addOne(a: Long): this.type = { builder += a; this }
    def result(): Chunk[Long]      = {
      val arr = builder.result()
      if (arr.length == 0) Chunk.empty
      else if (arr.length == 1) Chunk.Singleton(arr(0))
      else new Chunk.LongArray(arr)
    }
  }

  private[chunk] final class FloatChunkBuilder(initialCapacity: Int) extends ChunkBuilder[Float] {
    private[this] val builder       = ArrayBuilder.make[Float]
    def addOne(a: Float): this.type = { builder += a; this }
    def result(): Chunk[Float]      = {
      val arr = builder.result()
      if (arr.length == 0) Chunk.empty
      else if (arr.length == 1) Chunk.Singleton(arr(0))
      else new Chunk.FloatArray(arr)
    }
  }

  private[chunk] final class DoubleChunkBuilder(initialCapacity: Int) extends ChunkBuilder[Double] {
    private[this] val builder        = ArrayBuilder.make[Double]
    def addOne(a: Double): this.type = { builder += a; this }
    def result(): Chunk[Double]      = {
      val arr = builder.result()
      if (arr.length == 0) Chunk.empty
      else if (arr.length == 1) Chunk.Singleton(arr(0))
      else new Chunk.DoubleArray(arr)
    }
  }

  private[chunk] final class BooleanChunkBuilder(initialCapacity: Int) extends ChunkBuilder[Boolean] {
    private[this] val builder         = ArrayBuilder.make[Boolean]
    def addOne(a: Boolean): this.type = { builder += a; this }
    def result(): Chunk[Boolean]      = {
      val arr = builder.result()
      if (arr.length == 0) Chunk.empty
      else if (arr.length == 1) Chunk.Singleton(arr(0))
      else new Chunk.BooleanArray(arr)
    }
  }

  private[chunk] final class CharChunkBuilder(initialCapacity: Int) extends ChunkBuilder[Char] {
    private[this] val builder      = ArrayBuilder.make[Char]
    def addOne(a: Char): this.type = { builder += a; this }
    def result(): Chunk[Char]      = {
      val arr = builder.result()
      if (arr.length == 0) Chunk.empty
      else if (arr.length == 1) Chunk.Singleton(arr(0))
      else new Chunk.CharArray(arr)
    }
  }
}
