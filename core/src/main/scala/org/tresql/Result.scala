package org.tresql

import java.sql.ResultSet
import CoreTypes.RowConverter
import org.tresql

import scala.collection.immutable.ListMap

/** Super trait of tresql results.
 * NOTE: Methods take(n: Int) and takeWhile(cond: T => Boolean) does not close underlying result resources
 *       (due to the fact that original iterator is not completely consumed).
 *       Original result set must be closed explicitly after resulting iterator is processed.
 * */
trait Result[+T <: RowLike] extends Iterator[T] with RowLike with TypedResult[T] {

  def columns: Seq[Column] = 0 until columnCount map column
  def values: Seq[Any] = (0 until columnCount).map(this(_))

  def toListOfVectors: List[Vector[Any]] = this.map(_.rowToVector).toList
  def toListOfMaps: List[Map[String, Any]] = this.map(_.toMap).toList
  def elIterator: Iterator[Any] = this.map(_.toMap)

  private[this] lazy val _rowView = new RowView(this)
  /** Current row as a {{{RowLike}}} which, unlike this result, is not a {{{Result}}}.
   * Can be used to distinguish rows from nested results when traversing result from outside.
   * NOTE: View is not a snapshot, it reflects current row and is valid until {{{next()}}} is called. */
  def rowView: DynamicRow = _rowView

  /** Is implemented in {{{DMLResult}}} */
  def affectedRowCount: Int = ???

  /**
   * iterates through this result rows as well as these of descendant result
   * ensures execution of dml (update, insert, delete) expressions in colums otherwise
   * has no side effect.
   */
  def execute: Unit = foreach { r =>
    {
      var i = 0
      while (i < columnCount) {
        this(i) match {
          case r: Result[_] => r.execute
          case _ =>
        }
        i += 1
      }
    }
  }

  /** Close underlying database resources related to this result and also related database connection.
    * Default implementation does nothing.
    */
  def closeWithDb: Unit = {}

  /**
   * Returns first row from result or throws {{{NoSuchElementException}}}
   * NOTE:  This method does not closes underlying result resources.
   *        {{{RowLike.close}}} must be called explicitly.
   * */
  def head: T = headOption.getOrElse(throw new NoSuchElementException("No rows in result"))
  /**
   * Returns first row from result as an Option
   * NOTE:  This method does not closes underlying result resources.
   *        {{{RowLike.close}}} must be called explicitly.
   * */
  def headOption: Option[T] = if (hasNext) Option(next()) else None
  /**
   * Returns first row from result or throws {{{NoSuchElementException}}} if no row found
   * or {{{TooManyRowsException}}} if more than one row found.
   * NOTE:  This method does not closes underlying result resources.
   *        {{{RowLike.close}}} must be called explicitly.
   * */
  def unique: T = uniqueOption.getOrElse(throw new NoSuchElementException("No rows in result"))
  /**
   * Returns first row from result as an Option or throws {{{TooManyRowsException}}} if more than one row found.
   * NOTE:  This method does not closes underlying result resources.
   *        {{{RowLike.close}}} must be called explicitly.
   * */
  def uniqueOption: Option[T] =
      if (hasNext) {
        val v = next()
        if (!isLast) throw new TooManyRowsException("More than one row for unique result")
        else Option(v)
      } else None

  def isLast: Boolean

  /** needs to be overriden since super class implementation calls hasNext method */
  override def toString = getClass.toString + columns.mkString("(", ",", ")")
}

trait DynamicResult extends Result[DynamicRow] with DynamicRow

trait SelectResult[T <: RowLike] extends Result[T] {
  private[tresql] def rs: ResultSet
  private[tresql] def cols: Vector[Column]
  private[tresql] def env: Env
  private[tresql] def sql: String
  private[tresql] def bindVariables: List[Expr]
  private[tresql] def maxSize: Int = 0
  private[tresql] def _columnCount: Int = -1
  private[tresql] val (colMap, exprCols) = {
    val cwi = cols.zipWithIndex
    (cwi.filter(_._1.name != null).map(t => t._1.name -> t._2).toMap, cwi.filter(_._1.expr != null))
  }

  private[this] val md = rs.getMetaData
  private[this] val st = rs.getStatement
  private[this] val children = new Array[Any](cols.length)
  private[this] var rsHasNext = true; private[this] var nextCalled = true
  private[this] var closed = false
  private[this] var rowCount = 0

  /** calls jdbc result set next method. after jdbc result set next method returns false closes this result */
  def hasNext = {
    if (rsHasNext && nextCalled) {
      rsHasNext = rs.next; nextCalled = false
      if (rsHasNext) {
        exprCols foreach { c => children(c._2) = c._1.expr() }
      } else close
    }
    rsHasNext
  }
  def next(): T = {
    nextCalled = true
    if (maxSize > 0) {
      env.rowCount += 1
      maxSizeControl
    }
    this.asInstanceOf[T]
  }

  private def maxSizeControl = {
    def msg = s"""Result max row count ($maxSize) exceeded. SQL:
      |$sql
      |Bind variables:
      |${bindVariables.mkString(", ")}"""
      .stripMargin
    if (env.rowCount > maxSize) throw new TooManyRowsException(msg)
  }

  def apply(columnIndex: Int) = {
    if (cols(columnIndex).idx != -1) asAny(cols(columnIndex).idx)
    else children(columnIndex)
  }
  override def apply[T](columnIndex: Int, clazz: Class[T]) =
    if (cols(columnIndex).idx != -1) rs.getObject(cols(columnIndex).idx, clazz)
    else children(columnIndex).asInstanceOf[T]

  //fall back to rs.findColumn method in the case hidden column is referenced
  def apply(columnLabel: String) = colMap get columnLabel map (this(_)) getOrElse asAny(rs.findColumn(columnLabel))
  def typed[T:Manifest](columnLabel: String): T = typed[T](colMap(columnLabel))

  def columnCount = if (_columnCount == -1) cols.length else _columnCount
  override def column(idx: Int) = cols(idx)
  def jdbcResult = rs
  override def isLast = jdbcResult.isLast
  override def close: Unit = {
    if (closed) return
    rs.close
    env.result = null
    if (!env.reusableExpr && st != null) st.close
    closed = true
  }

  override def closeWithDb: Unit = {
    close
    env.conn.close
  }

  //concrete type return methods
  override def int(columnIndex: Int): Int = {
    if (cols(columnIndex).idx != -1) rs.getInt(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[Int]
  }
  override def int(columnLabel: String): Int = int(colMap(columnLabel))
  override def long(columnIndex: Int): Long = {
    if (cols(columnIndex).idx != -1) rs.getLong(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[Long]
  }
  override def long(columnLabel: String): Long = long(colMap(columnLabel))
  override def double(columnIndex: Int): Double = {
    if (cols(columnIndex).idx != -1) rs.getDouble(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[Double]
  }
  override def double(columnLabel: String): Double = double(colMap(columnLabel))
  override def bigdecimal(columnIndex: Int): BigDecimal = {
    if (cols(columnIndex).idx != -1) {
      val bd = rs.getBigDecimal(cols(columnIndex).idx); if (rs.wasNull) null else BigDecimal(bd)
    } else children(columnIndex).asInstanceOf[BigDecimal]
  }
  override def bigdecimal(columnLabel: String): BigDecimal = bigdecimal(colMap(columnLabel))
  override def bigint(columnIndex: Int): BigInt = {
    if (cols(columnIndex).idx != -1) {
      val bd = rs.getBigDecimal(cols(columnIndex).idx); if (rs.wasNull) null else BigInt(bd.toBigInteger)
    } else children(columnIndex).asInstanceOf[BigInt]
  }
  override def bigint(columnLabel: String): BigInt = bigint(colMap(columnLabel))
  override def string(columnIndex: Int): String = {
    if (cols(columnIndex).idx != -1) rs.getString(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[String]
  }
  override def string(columnLabel: String): String = string(colMap(columnLabel))
  override def date(columnIndex: Int): java.sql.Date = {
    if (cols(columnIndex).idx != -1) rs.getDate(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[java.sql.Date]
  }
  override def date(columnLabel: String): java.sql.Date = date(colMap(columnLabel))
  override def timestamp(columnIndex: Int): java.sql.Timestamp = {
    if (cols(columnIndex).idx != -1) rs.getTimestamp(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[java.sql.Timestamp]
  }
  override def timestamp(columnLabel: String): java.sql.Timestamp = timestamp(colMap(columnLabel))
  override def time(columnIndex: Int): java.sql.Time = {
    if (cols(columnIndex).idx != -1) rs.getTime(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[java.sql.Time]
  }
  override def time(columnLabel: String): java.sql.Time = time(colMap(columnLabel))
  override def boolean(columnIndex: Int): Boolean = {
    if (cols(columnIndex).idx != -1) rs.getBoolean(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[Boolean]
  }
  override def boolean(columnLabel: String): Boolean = boolean(colMap(columnLabel))
  override def bytes(columnIndex: Int): Array[Byte] = {
    if (cols(columnIndex).idx != -1) rs.getBytes(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[Array[Byte]]
  }
  override def bytes(columnLabel: String) = bytes(colMap(columnLabel))
  override def stream(columnIndex: Int) = {
    if (cols(columnIndex).idx != -1) rs.getBinaryStream(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[java.io.InputStream]
  }
  override def stream(columnLabel: String) = stream(colMap(columnLabel))
  override def reader(columnIndex: Int) = {
    if (cols(columnIndex).idx != -1) rs.getCharacterStream(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[java.io.Reader]
  }
  override def reader(columnLabel: String) = reader(colMap(columnLabel))
  override def blob(columnIndex: Int) = {
    if (cols(columnIndex).idx != -1) rs.getBlob(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[java.sql.Blob]
  }
  override def blob(columnLabel: String) = blob(colMap(columnLabel))
  override def clob(columnIndex: Int) = {
    if (cols(columnIndex).idx != -1) rs.getClob(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[java.sql.Clob]
  }
  override def clob(columnLabel: String) = clob(colMap(columnLabel))

  //java type support
  override def jInt(columnIndex: Int): java.lang.Integer = {
    if (cols(columnIndex).idx != -1) {
      val x = rs.getInt(cols(columnIndex).idx)
      if (rs.wasNull()) null else java.lang.Integer.valueOf(x)
    } else children(columnIndex).asInstanceOf[java.lang.Integer]
  }
  override def jInt(columnLabel: String): java.lang.Integer = jInt(colMap(columnLabel))
  override def jLong(columnIndex: Int): java.lang.Long = {
    if (cols(columnIndex).idx != -1) {
      val x = rs.getLong(cols(columnIndex).idx)
      if (rs.wasNull()) null else java.lang.Long.valueOf(x)
    } else children(columnIndex).asInstanceOf[java.lang.Long]
  }
  override def jLong(columnLabel: String): java.lang.Long = jLong(colMap(columnLabel))
  override def jDouble(columnIndex: Int): java.lang.Double = {
    if (cols(columnIndex).idx != -1) {
      val x = rs.getDouble(cols(columnIndex).idx)
      if (rs.wasNull()) null else java.lang.Double.valueOf(x)
    } else children(columnIndex).asInstanceOf[java.lang.Double]
  }
  override def jDouble(columnLabel: String): java.lang.Double = jDouble(colMap(columnLabel))
  override def jBigDecimal(columnIndex: Int): java.math.BigDecimal = {
    if (cols(columnIndex).idx != -1) rs.getBigDecimal(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[java.math.BigDecimal]
  }
  override def jBigDecimal(columnLabel: String): java.math.BigDecimal = jBigDecimal(colMap(columnLabel))
  override def jBigInteger(columnIndex: Int): java.math.BigInteger = {
    if (cols(columnIndex).idx != -1) {
      val bd = rs.getBigDecimal(cols(columnIndex).idx); if (rs.wasNull()) null else bd.toBigInteger
    } else children(columnIndex).asInstanceOf[java.math.BigInteger]
  }
  override def jBigInteger(columnLabel: String): java.math.BigInteger = jBigInteger(colMap(columnLabel))
  override def jBoolean(columnIndex: Int): java.lang.Boolean = {
    if (cols(columnIndex).idx != -1) {
      val x = rs.getBoolean(cols(columnIndex).idx)
      if (rs.wasNull()) null else java.lang.Boolean.valueOf(x)
    } else children(columnIndex).asInstanceOf[java.lang.Boolean]
  }
  override def jBoolean(columnLabel: String): java.lang.Boolean = jBoolean(colMap(columnLabel))
  override def array(columnIndex: Int): java.sql.Array = {
    if (cols(columnIndex).idx != -1) rs.getArray(cols(columnIndex).idx)
    else children(columnIndex).asInstanceOf[java.sql.Array]
  }
  override def result(columnIndex: Int): Result[_ <: RowLike] = {
    if (cols(columnIndex).idx != -1) sys.error(s"Cannot not extract tresql result from jdbc, must be child query")
    else children(columnIndex).asInstanceOf[org.tresql.Result[_ <: RowLike]]
  }

  private def asAny(pos: Int): Any = {
    import java.sql.Types._
    md.getColumnType(pos) match {
      case BINARY | BLOB | DATALINK | DISTINCT | JAVA_OBJECT | LONGVARBINARY | NULL |
        OTHER | REF | STRUCT | VARBINARY => rs.getObject(pos)
      //scala BigDecimal is returned instead of java.math.BigDecimal
      //because it can be easily compared using standart operators (==, <, >, etc)
      case DECIMAL | NUMERIC =>
        val bd = rs.getBigDecimal(pos); if (rs.wasNull) null else BigDecimal(bd)
      case BIGINT | INTEGER | SMALLINT | TINYINT =>
        val v = rs.getLong(pos); if (rs.wasNull) null else v
      case BIT | BOOLEAN =>
        val v = rs.getBoolean(pos); if (rs.wasNull) null else v
      case VARCHAR | CHAR | CLOB | LONGVARCHAR | NCHAR | NCLOB | NVARCHAR | LONGNVARCHAR => rs.getString(pos)
      case DATE => rs.getDate(pos)
      case TIMESTAMP =>
        if ("timestamptz".equalsIgnoreCase(md.getColumnTypeName(pos)))
          rs.getObject(pos, classOf[java.time.OffsetDateTime])
        else rs.getTimestamp(pos)
      case TIME =>
        if ("timetz".equalsIgnoreCase(md.getColumnTypeName(pos)))
          rs.getObject(pos, classOf[java.time.OffsetTime])
        else rs.getTime(pos)
      case TIMESTAMP_WITH_TIMEZONE => rs.getObject(pos, classOf[java.time.OffsetDateTime])
      case TIME_WITH_TIMEZONE => rs.getObject(pos, classOf[java.time.OffsetTime])
      case DOUBLE | FLOAT | REAL => val v = rs.getDouble(pos); if (rs.wasNull) null else v
      case ARRAY => rs.getArray(pos)
      case _ => rs.getObject(pos) // ROWID, SQLXML, REF_CURSOR, vendor specific types
    }
  }
}

class DynamicSelectResult private[tresql] (
  private[tresql] val rs: ResultSet,
  private[tresql] val cols: Vector[Column],
  private[tresql] val env: Env,
  private[tresql] val sql: String,
  private[tresql] val bindVariables: List[Expr],
  override private[tresql] val maxSize: Int = 0,
  override private[tresql] val _columnCount: Int = -1
) extends SelectResult[DynamicRow] with DynamicResult { this_res =>
  case class DynamicRowImpl(override val values: Seq[Any]) extends DynamicRow {
    override def columns = cols
    override def apply(name: String) = values(colMap(name))
    override def apply(idx: Int) = values(idx)
    override def column(idx: Int) = columns(idx)
    override def columnCount: Int = this_res.columnCount
    override def typed[T: Manifest](idx: Int) = this(idx).asInstanceOf[T]
    override def typed[T: Manifest](name: String) = typed[T](colMap(name))
  }
  override def toList = map(r => DynamicRowImpl(r.values.map {
    case r: DynamicSelectResult => r.toList
    case x => x
  })).toList
}

object ArrayResult {
  def unapplySeq(ar: ArrayResult[_]) = Seq.unapplySeq(ar.values)
}

/** Result with one row */
trait ArrayResult[T <: RowLike] extends Result[T] {
  private var _hasNext = true
  def hasNext = if (_hasNext) {
    _hasNext = false
    values.nonEmpty
  } else false

  private lazy val cols = values.indices map { i =>
    Column(i, s"_${i + 1}", null)
  }

  override def isLast: Boolean = true
  def next(): T = this.asInstanceOf[T]

  def apply(name: String): Any = values(cols.indexWhere(_.name == name))
  def apply(idx: Int): Any = values(idx)
  def column(idx: Int): org.tresql.Column = cols(idx)
  override def columns: Seq[Column] = cols
  def columnCount: Int = values.size
  override def typed[T: Manifest](idx: Int) = apply(idx).asInstanceOf[T]
  override def typed[T: Manifest](name: String) = apply(name).asInstanceOf[T]

  override def hashCode = values.hashCode
  override def equals(obj: Any) = {
    values.equals(obj)
  }

  override def elIterator: Iterator[Any] = values.iterator.map {
    case r: Result[_] => r.elIterator.toSeq
    case x => x
  }
  override def toString = values.mkString("ArrayResult(", ", ", ")")
}

class DynamicArraySelectResult(select: DynamicSelectResult)
  extends ArrayResult[DynamicRow] with DynamicResult {
  private [this] val cols = Vector(Column(0, null, null))
  override def hasNext: Boolean = select.hasNext
  override def next(): DynamicRow = {
    select.next()
    this
  }
  override def isLast: Boolean = select.isLast
  override def columns: Seq[Column] = cols
  override def columnCount: Int = 1
  override def column(idx: Int): Column = columns(idx)
  override def apply(idx: Int): Any = {
    if (idx != 0) throw new ArrayIndexOutOfBoundsException(idx)
    if (select.columnCount == 1) select(0) else select.rowView
  }
  override def elIterator: Iterator[Any] = this.map(_.colValue(0))
  override def values: Seq[Any] = elIterator.toSeq
  override def close: Unit = select.close
  override def closeWithDb: Unit = select.closeWithDb
  override def toString: String = s"${getClass.getName}@$hashCode"
}

class DynamicArrayResult(override val values: List[Any])
  extends ArrayResult[DynamicArrayResult] with DynamicResult

/** Converts inner result RowLike elements to type T.
 * head..., unique... methods closes underlying result. */
class CompiledResult[T <: RowLike](
   innerRes: Result[RowLike],
   converter: RowConverter[T],
 ) extends Result[T] {
  override def hasNext: Boolean = innerRes.hasNext
  override def next(): T = converter(innerRes.next())
  override def isLast: Boolean = innerRes.isLast
  override def columns: Seq[Column] = innerRes.columns
  override def values: Seq[Any] = innerRes.values
  override def toListOfVectors: List[Vector[Any]] = innerRes.toListOfVectors
  override def toListOfMaps: List[Map[String, Any]] = innerRes.toListOfMaps
  override def elIterator: Iterator[Any] = innerRes.elIterator
  override def affectedRowCount: Int = innerRes.affectedRowCount
  override def execute: Unit = innerRes.execute
  override def closeWithDb: Unit = innerRes.closeWithDb
  override def head: T = try super.head finally close
  override def headOption: Option[T] = try super.headOption finally close
  override def unique: T = try super.unique finally close
  override def uniqueOption: Option[T] = try super.uniqueOption finally close
  def apply(idx: Int): Any = innerRes(idx)
  def apply(name: String): Any = innerRes(name)
  def column(idx: Int): Column = innerRes.column(idx)
  def columnCount: Int = innerRes.columnCount
  override def typed(columnIndex: Int, manifestName: String): Any = innerRes.typed(columnIndex, manifestName)
  def typed[T: Manifest](name: String): T = innerRes.typed[T](name)
  override def close: Unit = innerRes.close
}

case class SingleValueResult[T](value: T) extends ArrayResult[SingleValueResult[T]]
  with DynamicResult {
  val col = Column(0, "value", null)
  override def next() = this
  override def columnCount = 1
  override def column(idx: Int) = col
  override def apply(idx: Int) = value
  override def typed[T: Manifest](name: String) = value.asInstanceOf[T]
  override def apply(name: String) = if (name == "value") value else sys.error("column not found: " + name)
  override def toString = s"SingleValueResult = $value"
}

trait DMLResult extends ArrayResult[DMLResult]
  with DynamicResult {
  def count: Option[Int]
  def children: List[(String, Any)]
  def id: Option[Any] = None

  override def next() = this
  // Members declared in org.tresql.RowLike
  override def apply(name: String): Any = ???
  override def apply(idx: Int): Any = idx match {
    case 0 => count getOrElse children
    case 1 => if (children.isEmpty) id.get else children
    case 2 => id.get
  }
  override def column(idx: Int): org.tresql.Column = ???
  override def columnCount: Int = {
    //ATTENTION! if all three items to be added are put non separate lines expression gives wrong result
    count.map(_ => 1).getOrElse(0) + id.map(_ => 1).getOrElse(0) + (if (children.isEmpty) 0 else 1)
  }

  override def affectedRowCount: Int = count.getOrElse(0)

  // Members declared in org.tresql.Typed
  override def typed[T: Manifest](name: String): T = ???

  /* Compatibility with previous tresql versions
  Can be following combinations:
    count, count -> children, count -> id, children, (count -> children) -> id
  */
  override def hashCode = compatibilityObj.hashCode
  override def equals(obj: Any) = obj match {
    case dml: DMLResult => compatibilityObj == dml.compatibilityObj
    case x => compatibilityObj == x
  }
  def compatibilityObj: Any = {
    val x = (count, children, id) match {
      case (Some(c), ch, None) if ch.isEmpty => c
      case (Some(c), ch, None) if ch.nonEmpty => c -> compatibilityChildren
      case (None, ch, None) if ch.nonEmpty => compatibilityChildren
      case (Some(c), ch, Some(id)) if ch.isEmpty => c -> id
      case (Some(c), ch, Some(id)) if ch.nonEmpty => (c -> compatibilityChildren) -> id
      case a => a
    }
    x
  }
  private def compatibilityChildren: List[Any] = children.map (t => t._1 -> (t._2 match {
    case dml: DMLResult => dml.compatibilityObj
    case l: List[_] => l map {
      case dml: DMLResult => dml.compatibilityObj
      case x => x
    }
    case x => x
  }))

  override def toString = s"""new ${getClass.getSimpleName}($countToString$childrenToString$idToString)"""
  private def countToString = count.map(c => s"count = Some($c)").getOrElse("None")
  private def childrenToString = if (children.isEmpty) "" else s", children = $children"
  private def idToString = id.map(id => s", id = Some($id)").getOrElse("")
}

class DeleteResult(
  override val count: Option[Int],
  override val children: List[(String, Any)] = Nil
) extends DMLResult

class UpdateResult(
  override val count: Option[Int] = None,
  override val children: List[(String, Any)] = Nil
) extends DMLResult {
  private[tresql] def this(r: DMLResult) = this(r.count, r.children)
}

class InsertResult(
  override val count: Option[Int],
  override val children: List[(String, Any)] = Nil,
  override val id: Option[Any] = None
) extends DMLResult

class Column(val idx: Int, val name: String, private[tresql] val expr: Expr) {
  def isResult: Boolean = expr != null
  override def toString: String = s"Column(idx = $idx, name = $name, child_expr = $expr)"
}
object Column {
  def apply(idx: Int, name: String, expr: Expr) =
    new Column(idx, name, expr)
}

class TooManyRowsException(message: String) extends RuntimeException(message)

trait RowLike extends Typed with AutoCloseable {
  def apply(idx: Int): Any
  def apply(name: String): Any
  def apply[T](idx: Int, clazz: Class[T]): T = ???
  def int(idx: Int) = typed[Int](idx)
  def int(name: String) = typed[Int](name)
  def i(idx: Int) = int(idx)
  def i(name: String) = int(name)
  def long(idx: Int) = typed[Long](idx)
  def long(name: String) = typed[Long](name)
  def l(idx: Int) = long(idx)
  def l(name: String) = long(name)
  def double(idx: Int) = typed[Double](idx)
  def double(name: String) = typed[Double](name)
  def dbl(idx: Int) = double(idx)
  def dbl(name: String) = double(name)
  def bigdecimal(idx: Int) = typed[BigDecimal](idx)
  def bigdecimal(name: String) = typed[BigDecimal](name)
  def bigint(idx: Int) = typed[BigInt](idx)
  def bigint(name: String) = typed[BigInt](name)
  def bd(idx: Int) = bigdecimal(idx)
  def bd(name: String) = bigdecimal(name)
  def string(idx: Int) = typed[String](idx)
  def string(name: String) = typed[String](name)
  def s(idx: Int) = string(idx)
  def s(name: String) = string(name)
  def date(idx: Int) = typed[java.sql.Date](idx)
  def date(name: String) = typed[java.sql.Date](name)
  def d(idx: Int) = date(idx)
  def d(name: String) = date(name)
  def timestamp(idx: Int) = typed[java.sql.Timestamp](idx)
  def timestamp(name: String) = typed[java.sql.Timestamp](name)
  def t(idx: Int) = timestamp(idx)
  def t(name: String) = timestamp(name)
  def time(idx: Int) = typed[java.sql.Time](idx)
  def time(name: String) = typed[java.sql.Time](name)
  def boolean(idx: Int) = typed[Boolean](idx)
  def boolean(name: String) = typed[Boolean](name)
  def bl(idx: Int) = boolean(idx)
  def bl(name: String) = boolean(name)
  def bytes(idx: Int) = typed[Array[Byte]](idx)
  def bytes(name: String) = typed[Array[Byte]](name)
  def b(idx: Int) = bytes(idx)
  def b(name: String) = bytes(name)
  def stream(idx: Int) = typed[java.io.InputStream](idx)
  def stream(name: String) = typed[java.io.InputStream](name)
  def bs(idx: Int) = stream(idx)
  def bs(name: String) = stream(name)
  def blob(idx: Int) = typed[java.sql.Blob](idx)
  def blob(name: String) = typed[java.sql.Blob](name)
  def reader(idx: Int) = typed[java.io.Reader](idx)
  def reader(name: String) = typed[java.io.Reader](name)
  def clob(idx: Int) = typed[java.sql.Clob](idx)
  def clob(name: String) = typed[java.sql.Clob](name)
  def result(idx: Int) = typed[Result[_ <: RowLike]](idx)
  def result(name: String) = typed[Result[_ <: RowLike]](name)
  def r(idx: Int) = result(idx)
  def r(name: String) = result(name)
  def jInt(idx: Int) = typed[java.lang.Integer](idx)
  def jInt(name: String) = typed[java.lang.Integer](name)
  def ji(idx: Int) = jInt(idx)
  def ji(name: String) = jInt(name)
  def jLong(idx: Int) = typed[java.lang.Long](idx)
  def jLong(name: String) = typed[java.lang.Long](name)
  def jl(idx: Int) = jLong(idx)
  def jl(name: String) = jLong(name)
  def jBoolean(idx: Int) = typed[java.lang.Boolean](idx)
  def jBoolean(name: String) = typed[java.lang.Boolean](name)
  def jbl(idx: Int) = jBoolean(idx)
  def jbl(name: String) = jBoolean(name)
  def jDouble(idx: Int) = typed[java.lang.Double](idx)
  def jDouble(name: String) = typed[java.lang.Double](name)
  def jdbl(idx: Int) = jDouble(idx)
  def jdbl(name: String) = jDouble(name)
  def jBigDecimal(idx: Int) = typed[java.math.BigDecimal](idx)
  def jBigDecimal(name: String) = typed[java.math.BigDecimal](name)
  def jBigInteger(idx: Int) = typed[java.math.BigInteger](idx)
  def jBigInteger(name: String) = typed[java.math.BigInteger](name)
  def jbd(idx: Int) = jBigDecimal(idx)
  def jbd(name: String) = jBigDecimal(name)
  def array(idx: Int) = typed[java.sql.Array](idx)
  def array(name: String) = typed[java.sql.Array](name)
  def listOfRows(idx: Int): List[this.type] = this(idx).asInstanceOf[List[this.type]]
  def listOfRows(name: String) = this(name).asInstanceOf[List[this.type]]
  /** Column value with nested results, arrays and iterators converted to scala collections */
  private[tresql] def colValue(idx: Int): Any = this(idx) match {
    case r: DynamicArraySelectResult => r.elIterator.toSeq
    case r: Result[_] => r.toListOfMaps
    case r: RowLike => r.toMap
    case a: java.sql.Array => a.getArray
    case i: Iterator[_] => i.toSeq
    case x => x
  }
  /** Converts row to map preserving column sequence.
   *  null value column names make as _idx, where idx is number over null value columns */
  def toMap: Map[String, Any] = (0 until columnCount)
    .map(i => column(i).name -> colValue(i))
    .foldLeft(ListMap[String, Any]() -> 1) { case ((r, i), c@(n, v)) =>
      // use ListMap to preserve column sequence
      if (n == null) (r + (s"_$i" -> v), i + 1) else (r + c, i)
    }._1
  /** name {{{toVector}}} is defined in {{{trait TranversableOnce}}} */
  def rowToVector: Vector[Any] = {
    def anyToVal(v: Any): Any = v match {
      case r: DynamicArraySelectResult => r.elIterator.toSeq
      case r: Result[_] => r.toListOfVectors
      case r: RowLike => r.rowToVector
      case a: java.sql.Array => a.getArray
      case i: Iterable[_] => (i map anyToVal).toVector
      case i: Iterator[_] => (i map anyToVal).toVector
      case p: Product => (p.productIterator map anyToVal).toVector
      case x => x
    }
    val b = new scala.collection.mutable.ListBuffer[Any]
    var i = 0
    while (i < columnCount) {
      b += anyToVal(this(i))
      i += 1
    }
    Vector(b.toSeq: _*)
  }
  def columnCount: Int
  def column(idx: Int): Column
  def columns: Seq[Column]
  def values: Seq[Any]
  /** Close underlying database resources related to this result. Default implementation does nothing. */
  def close: Unit = {}
}

/** View of current row of underlying row. Is valid until underlying result {{{next()}}} method is called. */
class RowView private[tresql] (row: RowLike) extends DynamicRow {
  def apply(idx: Int): Any = row(idx)
  def apply(name: String): Any = row(name)
  def column(idx: Int): Column = row.column(idx)
  def columnCount: Int = row.columnCount
  def columns: Seq[Column] = row.columns
  def values: Seq[Any] = row.values
  override def typed(columnIndex: Int, manifestName: String): Any = row.typed(columnIndex, manifestName)
  def typed[T: Manifest](name: String): T = row.typed[T](name)
  override def toString: String = values.mkString("RowView(", ", ", ")")
}

trait DynamicRow extends RowLike with Dynamic {
  /* Dynamic objects */
  /**
   * Wrapper for dynamical result column access as Int
   * This uses scala.Dynamic feature.
   * Example usages:
   * {{{
   * val result: RowLike = ...
   * println(result.i.salary)
   * }}}
   *
   */
  private[tresql] object DynamicInt extends Dynamic {
    def selectDynamic(col: String) = int(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  private[tresql] object DynamicJInt extends Dynamic {
    def selectDynamic(col: String) = jInt(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  /**
   * Wrapper for dynamical result column access as Long
   * This uses scala.Dynamic feature.
   * Example usages:
   * {{{
   * val result: RowLike = ...
   * println(result.l.salary)
   * }}}
   *
   */
  private[tresql] object DynamicLong extends Dynamic {
    def selectDynamic(col: String) = long(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  private[tresql] object DynamicJLong extends Dynamic {
    def selectDynamic(col: String) = jLong(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  /**
   * Wrapper for dynamical result column access as Double
   * This uses scala.Dynamic feature.
   * Example usages:
   * {{{
   * val result: RowLike = ...
   * println(result.dbl.salary)
   * }}}
   *
   */
  private[tresql] object DynamicDouble extends Dynamic {
    def selectDynamic(col: String) = double(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  private[tresql] object DynamicJDouble extends Dynamic {
    def selectDynamic(col: String) = jDouble(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  /**
   * Wrapper for dynamical result column access as BigDecimal
   * This uses scala.Dynamic feature.
   * Example usages:
   * {{{
   * val result: RowLike = ...
   * println(result.bd.salary)
   * }}}
   *
   */
  private[tresql] object DynamicBigDecimal extends Dynamic {
    def selectDynamic(col: String) = bigdecimal(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  private[tresql] object DynamicJBigDecimal extends Dynamic {
    def selectDynamic(col: String) = jBigDecimal(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  /**
   * Wrapper for dynamical result column access as String
   * This uses scala.Dynamic feature.
   * Example usages:
   * {{{
   * val result: RowLike = ...
   * println(result.s.name)
   * }}}
   *
   */
  private[tresql] object DynamicString extends Dynamic {
    def selectDynamic(col: String) = string(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  /**
   * Wrapper for dynamical result column access as java.sql.Date
   * This uses scala.Dynamic feature.
   * Example usages:
   * {{{
   * val result: RowLike = ...
   * println(result.d.birthdate)
   * }}}
   *
   */
  private[tresql] object DynamicDate extends Dynamic {
    def selectDynamic(col: String) = date(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  /**
   * Wrapper for dynamical result column access as java.sql.Timestamp
   * This uses scala.Dynamic feature.
   * Example usages:
   * {{{
   * val result: RowLike = ...
   * println(result.t.eventTime)
   * }}}
   *
   */
  private[tresql] object DynamicTimestamp extends Dynamic {
    def selectDynamic(col: String) = timestamp(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  /**
   * Wrapper for dynamical result column access as Boolean
   * This uses scala.Dynamic feature.
   * Example usages:
   * {{{
   * val result: RowLike = ...
   * println(result.bl.is_active)
   * }}}
   *
   */
  private[tresql] object DynamicBoolean extends Dynamic {
    def selectDynamic(col: String) = boolean(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }

  private[tresql] object DynamicJBoolean extends Dynamic {
    def selectDynamic(col: String) = jBoolean(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  /**
   * Wrapper for dynamical result column access as org.tresql.Result
   * This uses scala.Dynamic feature.
   * Example usages:
   * {{{
   * val result: RowLike = ...
   * println(result.r.childResult)
   * }}}
   *
   */
  private[tresql] object DynamicResult extends Dynamic {
    def selectDynamic(col: String) = result(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  //wrappers for array and stream
  private[tresql] object DynamicByteArray extends Dynamic {
    def selectDynamic(col: String) = bytes(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  private[tresql] object DynamicStream extends Dynamic {
    def selectDynamic(col: String) = stream(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  private[tresql] object DynamicBlob extends Dynamic {
    def selectDynamic(col: String) = blob(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  private[tresql] object DynamicReader extends Dynamic {
    def selectDynamic(col: String) = reader(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  private[tresql] object DynamicClob extends Dynamic {
    def selectDynamic(col: String) = clob(col)
    def applyDynamic(col: String)(args: Any*) = selectDynamic(col)
  }
  def selectDynamic(name: String) = apply(name)
  def applyDynamic(name: String)(args: Any*) = selectDynamic(name)
  def int = DynamicInt
  def i = int
  def long = DynamicLong
  def l = long
  def double = DynamicDouble
  def dbl = double
  def bigdecimal = DynamicBigDecimal
  def bd = bigdecimal
  def string = DynamicString
  def s = string
  def date = DynamicDate
  def d = date
  def timestamp = DynamicTimestamp
  def t = timestamp
  def boolean = DynamicBoolean
  def bl = boolean
  def bytes = DynamicByteArray
  def b = bytes
  def stream = DynamicStream
  def bs = stream
  def blob = DynamicBlob
  def reader = DynamicReader
  def clob = DynamicClob
  def result = DynamicResult
  def r = result
  def jInt = DynamicJInt
  def ji = jInt
  def jLong = DynamicJLong
  def jl = jLong
  def jBoolean = DynamicJBoolean
  def jbl = jBoolean
  def jDouble = DynamicJDouble
  def jdbl = jDouble
  def jBigDecimal = DynamicJBigDecimal
  def jbd = jBigDecimal
}
