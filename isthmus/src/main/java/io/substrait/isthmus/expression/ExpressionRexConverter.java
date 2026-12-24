package io.substrait.isthmus.expression;

import com.google.common.collect.ImmutableList;
import com.google.common.math.LongMath;
import io.substrait.expression.AbstractExpressionVisitor;
import io.substrait.expression.EnumArg;
import io.substrait.expression.Expression;
import io.substrait.expression.Expression.FailureBehavior;
import io.substrait.expression.Expression.PrecisionTimeLiteral;
import io.substrait.expression.Expression.PrecisionTimestampLiteral;
import io.substrait.expression.Expression.PrecisionTimestampTZLiteral;
import io.substrait.expression.Expression.ScalarSubquery;
import io.substrait.expression.Expression.SetPredicate;
import io.substrait.expression.Expression.SingleOrList;
import io.substrait.expression.Expression.Switch;
import io.substrait.expression.FieldReference;
import io.substrait.expression.FieldReference.ReferenceSegment;
import io.substrait.expression.FunctionArg;
import io.substrait.expression.WindowBound;
import io.substrait.extension.SimpleExtension;
import io.substrait.isthmus.SubstraitRelNodeConverter;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.SubstraitTypeSystem;
import io.substrait.isthmus.TypeConverter;
import io.substrait.type.StringTypeVisitor;
import io.substrait.type.Type;
import io.substrait.util.DecimalUtil;
import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.calcite.avatica.util.ByteString;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCallBinding;
import org.apache.calcite.rex.RexFieldCollation;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLambdaRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexWindowBound;
import org.apache.calcite.rex.RexWindowBounds;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;

/**
 * ExpressionVisitor that converts Substrait Expression into Calcite Rex. Unsupported Expression
 * node will call visitFallback and throw UnsupportedOperationException.
 */
public class ExpressionRexConverter
    extends AbstractExpressionVisitor<RexNode, Context, RuntimeException>
    implements FunctionArg.FuncArgVisitor<RexNode, Context, RuntimeException> {
  private static final SqlIntervalQualifier YEAR_MONTH_INTERVAL =
      new SqlIntervalQualifier(
          org.apache.calcite.avatica.util.TimeUnit.YEAR,
          -1,
          org.apache.calcite.avatica.util.TimeUnit.MONTH,
          -1,
          SqlParserPos.QUOTED_ZERO);

  private static final long MILLIS_IN_DAY = TimeUnit.DAYS.toMillis(1);

  /** Calcite {@link RelDataTypeFactory} used for creating and managing relational types. */
  protected final RelDataTypeFactory typeFactory;

  /** Converter for mapping between Substrait and Calcite types. */
  protected final TypeConverter typeConverter;

  /** Calcite {@link RexBuilder} for constructing {@link org.apache.calcite.rex.RexNode}s. */
  protected final RexBuilder rexBuilder;

  /** Converter for Substrait scalar function invocations to Calcite {@link SqlOperator}s. */
  protected final ScalarFunctionConverter scalarFunctionConverter;

  /** Converter for Substrait window function invocations to Calcite {@link SqlOperator}s. */
  protected final WindowFunctionConverter windowFunctionConverter;

  /** Observer for supplied and inferred expression types. */
  protected final TypeObserver typeObserver;

  /** Converter for Substrait relational nodes to Calcite {@link RelNode}s, used for subqueries. */
  protected SubstraitRelNodeConverter relNodeConverter;

  /**
   * Creates an {@code ExpressionRexConverter} for converting Substrait expressions to Calcite Rex
   * nodes.
   *
   * @param typeFactory Calcite {@link org.apache.calcite.rel.type.RelDataTypeFactory} for type
   *     creation
   * @param scalarFunctionConverter converter for scalar function invocations
   * @param windowFunctionConverter converter for window function invocations
   * @param typeConverter converter for Substrait ↔ Calcite type mappings
   */
  public ExpressionRexConverter(
      RelDataTypeFactory typeFactory,
      ScalarFunctionConverter scalarFunctionConverter,
      WindowFunctionConverter windowFunctionConverter,
      TypeConverter typeConverter) {
    this(
        typeFactory,
        scalarFunctionConverter,
        windowFunctionConverter,
        typeConverter,
        TypeObserver.NOOP);
  }

  /**
   * Creates an {@code ExpressionRexConverter} with type observation enabled.
   *
   * @param typeFactory Calcite type factory for type creation
   * @param scalarFunctionConverter converter for scalar function invocations
   * @param windowFunctionConverter converter for window function invocations
   * @param typeConverter converter for Substrait and Calcite type mappings
   * @param typeObserver observer for supplied and independently inferred expression types
   */
  public ExpressionRexConverter(
      RelDataTypeFactory typeFactory,
      ScalarFunctionConverter scalarFunctionConverter,
      WindowFunctionConverter windowFunctionConverter,
      TypeConverter typeConverter,
      TypeObserver typeObserver) {
    this.typeFactory = typeFactory;
    this.typeConverter = typeConverter;
    this.rexBuilder = new RexBuilder(typeFactory);
    this.scalarFunctionConverter = scalarFunctionConverter;
    this.windowFunctionConverter = windowFunctionConverter;
    this.typeObserver = Objects.requireNonNull(typeObserver, "typeObserver");
  }

  /**
   * Sets the {@link SubstraitRelNodeConverter} used for converting subqueries.
   *
   * @param substraitRelNodeConverter converter for Substrait relational nodes
   */
  public void setRelNodeConverter(final SubstraitRelNodeConverter substraitRelNodeConverter) {
    this.relNodeConverter = substraitRelNodeConverter;
  }

  /**
   * Applies a nullable Substrait literal type to the {@link RexNode} built for its value.
   *
   * <p>Calcite gives every non-null {@link org.apache.calcite.rex.RexLiteral} a NOT NULL type, so a
   * nullable literal is represented as {@code CAST(literal AS nullable type)} — the same shape
   * {@link RexBuilder#makeLiteral(Object, RelDataType, boolean)} produces on a type mismatch.
   * {@link CallConverters#CAST} recognizes the nullability-only cast over a literal and folds it
   * back into a nullable literal on the way to Substrait.
   */
  private RexNode preserveNullability(RexNode node, Type type) {
    RelDataType calciteType = typeConverter.toCalcite(typeFactory, type);
    if (node.getType().isNullable() == calciteType.isNullable()) {
      return node;
    }
    return rexBuilder.makeAbstractCast(calciteType, node, false);
  }

  @Override
  public RexNode visit(Expression.NullLiteral expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(null, typeConverter.toCalcite(typeFactory, expr.getType()));
  }

  @Override
  public RexNode visit(Expression.UserDefinedAnyLiteral expr, Context context)
      throws RuntimeException {
    RexLiteral binaryLiteral =
        rexBuilder.makeBinaryLiteral(new ByteString(expr.value().toByteArray()));
    RelDataType type = typeConverter.toCalcite(typeFactory, expr.getType());
    return rexBuilder.makeReinterpretCast(type, binaryLiteral, rexBuilder.makeLiteral(false));
  }

  @Override
  public RexNode visit(Expression.UserDefinedStructLiteral expr, Context context)
      throws RuntimeException {
    // UserDefinedStructLiteral: Struct is just the ENCODING/REPRESENTATION of a UDT value.
    // The ROW is never nullable (it's just encoding). UDT nullability is carried by the
    // REINTERPRET target type: REINTERPRET(ROW(...), udt{nullable=true/false}).
    RelDataType type = typeConverter.toCalcite(typeFactory, expr.getType());
    RexNode structValue = toStructEncoding(expr.fields(), context);
    return rexBuilder.makeReinterpretCast(type, structValue, rexBuilder.makeLiteral(false));
  }

  @Override
  public RexNode visit(Expression.BoolLiteral expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(
        expr.value(), typeConverter.toCalcite(typeFactory, expr.getType()), true);
  }

  @Override
  public RexNode visit(Expression.I8Literal expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(
        expr.value(), typeConverter.toCalcite(typeFactory, expr.getType()), true);
  }

  @Override
  public RexNode visit(Expression.I16Literal expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(
        expr.value(), typeConverter.toCalcite(typeFactory, expr.getType()), true);
  }

  @Override
  public RexNode visit(Expression.I32Literal expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(
        expr.value(), typeConverter.toCalcite(typeFactory, expr.getType()), true);
  }

  @Override
  public RexNode visit(Expression.I64Literal expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(
        expr.value(), typeConverter.toCalcite(typeFactory, expr.getType()), true);
  }

  @Override
  public RexNode visit(Expression.FP32Literal expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(
        expr.value(), typeConverter.toCalcite(typeFactory, expr.getType()), true);
  }

  @Override
  public RexNode visit(Expression.FP64Literal expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(
        expr.value(), typeConverter.toCalcite(typeFactory, expr.getType()), true);
  }

  @Override
  public RexNode visit(Expression.FixedCharLiteral expr, Context context) throws RuntimeException {
    return makeCharacterLiteral(expr.value(), expr.getType());
  }

  @Override
  public RexNode visit(Expression.StrLiteral expr, Context context) throws RuntimeException {
    return makeCharacterLiteral(expr.value(), expr.getType());
  }

  @Override
  public RexNode visit(Expression.VarCharLiteral expr, Context context) throws RuntimeException {
    return makeCharacterLiteral(expr.value(), expr.getType());
  }

  /**
   * Substrait strings are Unicode, but a Calcite character type carries the type factory's default
   * character set, ISO-8859-1 unless configured otherwise, and Calcite rejects a literal value that
   * its character set cannot encode. Such a value is made in UTF-8 instead, with the same type and
   * collation, so that a literal the default character set can encode is unchanged.
   *
   * <p>Calcite also measures a character type in UTF-16 code units, where a Substrait varchar
   * counts characters, so a character outside the Basic Multilingual Plane makes the value longer
   * in Calcite than its declared length. Such a value gets a VARCHAR as long as it is in Calcite,
   * since a cast to the declared length would cut it.
   */
  private RexNode makeCharacterLiteral(String value, Type type) {
    RelDataType calciteType = typeConverter.toCalcite(typeFactory, type);
    if (calciteType.getSqlTypeName() == SqlTypeName.VARCHAR
        && calciteType.getPrecision() != RelDataType.PRECISION_NOT_SPECIFIED
        && value.length() > calciteType.getPrecision()) {
      calciteType =
          typeFactory.createTypeWithNullability(
              typeFactory.createSqlType(SqlTypeName.VARCHAR, value.length()),
              calciteType.isNullable());
    }
    Charset charset = calciteType.getCharset();
    if (charset != null && !charset.newEncoder().canEncode(value)) {
      calciteType =
          typeFactory.createTypeWithCharsetAndCollation(
              calciteType,
              StandardCharsets.UTF_8,
              Objects.requireNonNull(calciteType.getCollation()));
    }
    return rexBuilder.makeLiteral(value, calciteType, true);
  }

  @Override
  public RexNode visit(Expression.FixedBinaryLiteral expr, Context context)
      throws RuntimeException {
    return rexBuilder.makeLiteral(
        new ByteString(expr.value().toByteArray()),
        typeConverter.toCalcite(typeFactory, expr.getType()),
        true);
  }

  @Override
  public RexNode visit(Expression.UUIDLiteral expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(
        expr.value(), typeConverter.toCalcite(typeFactory, expr.getType()), true);
  }

  @Override
  public RexNode visit(Expression.BinaryLiteral expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(
        new ByteString(expr.value().toByteArray()),
        typeConverter.toCalcite(typeFactory, expr.getType()),
        true);
  }

  @Override
  public RexNode visit(PrecisionTimeLiteral expr, Context context) throws RuntimeException {
    SubstraitTypeSystem.requireSupportedPrecision(
        typeFactory.getTypeSystem(), SqlTypeName.TIME, "precision_time", expr.precision());

    return preserveNullability(
        rexBuilder.makeTimeLiteral(
            createTimeString(expr.value(), expr.precision()), expr.precision()),
        expr.getType());
  }

  /**
   * Creates a TimeString from a time value with the specified precision.
   *
   * <p>The time unit for the value is dictated by the supplied precision: the value counts
   * 10^-precision seconds, so precision 0 is seconds, 3 milliseconds, 6 microseconds and 9
   * nanoseconds, and every precision in between is a unit of its own.
   *
   * @param value the time value in the appropriate unit based on precision
   * @param precision the precision level
   * @return a TimeString representing the time value
   */
  protected TimeString createTimeString(long value, int precision) {
    long unitsPerSecond = unitsPerSecond(precision, "PrecisionTime");
    if (value < 0 || value >= 86_400L * unitsPerSecond) {
      // A precision_time is a time of day. Without this an out-of-range value reaches
      // TimeString.fromMillisOfDay, which reports a corrupt time string rather than the value.
      throw new IllegalArgumentException(
          String.format("Cannot handle PrecisionTime with out-of-range value %s.", value));
    }
    return TimeString.fromMillisOfDay(
            (int) TimeUnit.SECONDS.toMillis(secondsOf(value, unitsPerSecond)))
        .withNanos(nanosOf(value, unitsPerSecond));
  }

  @Override
  public RexNode visit(SingleOrList expr, Context context) throws RuntimeException {
    RexNode lhs = expr.condition().accept(this, context);
    return rexBuilder.makeIn(
        lhs,
        expr.options().stream().map(e -> e.accept(this, context)).collect(Collectors.toList()));
  }

  @Override
  public RexNode visit(Expression.DateLiteral expr, Context context) throws RuntimeException {
    return rexBuilder.makeLiteral(
        expr.value(), typeConverter.toCalcite(typeFactory, expr.getType()), true);
  }

  @Override
  public RexNode visit(PrecisionTimestampLiteral expr, Context context) throws RuntimeException {
    SubstraitTypeSystem.requireSupportedPrecision(
        typeFactory.getTypeSystem(),
        SqlTypeName.TIMESTAMP,
        "precision_timestamp",
        expr.precision());

    return preserveNullability(
        rexBuilder.makeTimestampLiteral(
            getTimestampString(expr.value(), expr.precision()), expr.precision()),
        expr.getType());
  }

  @Override
  public RexNode visit(PrecisionTimestampTZLiteral expr, Context context) throws RuntimeException {
    // TIMESTAMP_WITH_LOCAL_TIME_ZONE, not TIMESTAMP_TZ: that is the name TypeConverter maps
    // precision_timestamp_tz to, so the bound checked here is the one the converted type is
    // built against.
    SubstraitTypeSystem.requireSupportedPrecision(
        typeFactory.getTypeSystem(),
        SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE,
        "precision_timestamp_tz",
        expr.precision());

    return rexBuilder.makeLiteral(
        getTimestampString(expr.value(), expr.precision()),
        typeConverter.toCalcite(typeFactory, expr.getType()),
        true);
  }

  private TimestampString getTimestampString(long value, int precision) {
    long unitsPerSecond = unitsPerSecond(precision, "PrecisionTimestamp");
    long seconds = secondsOf(value, unitsPerSecond);
    // A TimestampString spans 0000-01-01 00:00:00 to 9999-12-31 23:59:59. Without this an
    // out-of-range value reaches DateTimeUtils, which renders the year modulo 10000, so the literal
    // names a different instant rather than reporting the value.
    if (seconds < -62_167_219_200L || seconds > 253_402_300_799L) {
      throw new IllegalArgumentException(
          String.format("Cannot handle PrecisionTimestamp with out-of-range value %s.", value));
    }
    return TimestampString.fromMillisSinceEpoch(TimeUnit.SECONDS.toMillis(seconds))
        .withNanos(nanosOf(value, unitsPerSecond));
  }

  /**
   * Returns how many units of a temporal value at the given precision make up one second.
   *
   * <p>Every precision from 0 to 9 is a unit, not just the multiples of three: {@code
   * algebra.proto} documents what 0, 3, 6, 9 and 12 mean and leaves the field an unbounded {@code
   * int32}, and Calcite types a literal by the fractional digits actually written, so {@code
   * TIMESTAMP '2024-01-01 00:00:00.12'} is precision 2.
   *
   * @param precision the fractional-second precision
   * @param typeName the Substrait type being converted, for the failure message
   * @return the number of units per second
   * @throws IllegalArgumentException if the precision is finer than nanoseconds or negative
   */
  private static long unitsPerSecond(int precision, String typeName) {
    if (precision < 0 || precision > 9) {
      // A nanosecond is the finest unit a TimeString or TimestampString carries.
      throw new IllegalArgumentException(
          String.format("Cannot handle %s with precision %d.", typeName, precision));
    }
    return LongMath.pow(10, precision);
  }

  /**
   * Returns the whole seconds in a temporal value, rounding towards negative infinity rather than
   * towards zero. Before the epoch the value is negative, and both {@link TimeString#withNanos} and
   * {@link TimestampString#withNanos} reject the negative remainder that truncation would leave.
   *
   * @param value the temporal value
   * @param unitsPerSecond the number of units of that value per second
   * @return the whole seconds
   */
  private static long secondsOf(long value, long unitsPerSecond) {
    return Math.floorDiv(value, unitsPerSecond);
  }

  /**
   * Returns the sub-second part of a temporal value in nanoseconds, always in [0, 1_000_000_000).
   *
   * @param value the temporal value
   * @param unitsPerSecond the number of units of that value per second
   * @return the sub-second part in nanoseconds
   */
  private static int nanosOf(long value, long unitsPerSecond) {
    return (int) (Math.floorMod(value, unitsPerSecond) * (1_000_000_000L / unitsPerSecond));
  }

  @Override
  public RexNode visit(Expression.IntervalYearLiteral expr, Context context)
      throws RuntimeException {
    return preserveNullability(
        rexBuilder.makeIntervalLiteral(
            new BigDecimal(expr.years() * 12 + expr.months()), YEAR_MONTH_INTERVAL),
        expr.getType());
  }

  @Override
  public RexNode visit(Expression.IntervalDayLiteral expr, Context context)
      throws RuntimeException {
    long milliseconds =
        expr.precision() > 3
            ? (expr.subseconds() / (int) Math.pow(10, expr.precision() - 3))
            : (expr.subseconds() * (int) Math.pow(10, 3 - expr.precision()));
    // The value is in milliseconds, which is what Calcite's own interval literals carry, while the
    // type keeps the declared interval_day<P> so the precision survives the round trip. A
    // sub-millisecond component therefore does not: it is truncated by the conversion above.
    // Taking the type from the converter rather than building a qualifier here is what applies the
    // precision bound and the literal's nullability, as every other literal visit does.
    return rexBuilder.makeLiteral(
        new BigDecimal((expr.days() * MILLIS_IN_DAY + expr.seconds() * 1_000L + milliseconds)),
        typeConverter.toCalcite(typeFactory, expr.getType()),
        true);
  }

  @Override
  public RexNode visit(Expression.DecimalLiteral expr, Context context) throws RuntimeException {
    byte[] value = expr.value().toByteArray();
    BigDecimal decimal = DecimalUtil.getBigDecimalFromBytes(value, expr.scale(), 16);
    return rexBuilder.makeLiteral(
        decimal, typeConverter.toCalcite(typeFactory, expr.getType()), true);
  }

  @Override
  public RexNode visit(Expression.StructLiteral expr, Context context) throws RuntimeException {
    List<RexNode> fieldNodes =
        expr.fields().stream().map(f -> f.accept(this, context)).collect(Collectors.toList());
    RelDataType structType = typeConverter.toCalcite(typeFactory, expr.getType());
    return rexBuilder.makeCall(structType, SqlStdOperatorTable.ROW, fieldNodes);
  }

  @Override
  public RexNode visit(Expression.ListLiteral expr, Context context) throws RuntimeException {
    List<RexNode> args =
        expr.values().stream().map(l -> l.accept(this, context)).collect(Collectors.toList());
    // expr.getType() carries the nullability of the list itself, which Calcite would otherwise
    // infer as non-nullable from the elements
    RelDataType listType = typeConverter.toCalcite(typeFactory, expr.getType());
    return rexBuilder.makeCall(listType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR, args);
  }

  @Override
  public RexNode visit(Expression.NestedStruct expr, Context context) {
    List<RexNode> fieldNodes =
        expr.fields().stream().map(f -> f.accept(this, context)).collect(Collectors.toList());
    // expr.getType() carries the nullability of the NestedStruct itself
    RelDataType structType = typeConverter.toCalcite(typeFactory, expr.getType());
    return rexBuilder.makeCall(structType, SqlStdOperatorTable.ROW, fieldNodes);
  }

  @Override
  public RexNode visit(Expression.NestedList expr, Context context) {
    List<RexNode> args =
        expr.values().stream().map(e -> e.accept(this, context)).collect(Collectors.toList());

    // to preserve NestedList nullability
    RelDataType elementType;
    if (args.isEmpty()) {
      throw new IllegalStateException("NestedList must have at least 1 element");
    } else {
      elementType = args.get(0).getType();
    }
    RelDataType nestedListType = typeFactory.createArrayType(elementType, -1);
    nestedListType = typeFactory.createTypeWithNullability(nestedListType, expr.nullable());

    return rexBuilder.makeCall(nestedListType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR, args);
  }

  @Override
  public RexNode visit(Expression.EmptyListLiteral expr, Context context) throws RuntimeException {
    RelDataType calciteType = typeConverter.toCalcite(typeFactory, expr.getType());
    return rexBuilder.makeCall(
        calciteType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR, Collections.emptyList());
  }

  @Override
  public RexNode visit(Expression.MapLiteral expr, Context context) throws RuntimeException {
    List<RexNode> args =
        expr.values().entrySet().stream()
            .flatMap(
                entry ->
                    Stream.of(
                        entry.getKey().accept(this, context),
                        entry.getValue().accept(this, context)))
            .collect(Collectors.toList());
    // expr.getType() carries the nullability of the map itself, which Calcite would otherwise
    // infer as non-nullable from the keys and values
    RelDataType mapType = typeConverter.toCalcite(typeFactory, expr.getType());
    return rexBuilder.makeCall(mapType, SqlStdOperatorTable.MAP_VALUE_CONSTRUCTOR, args);
  }

  @Override
  public RexNode visit(Expression.NestedMap expr, Context context) {
    List<RexNode> args =
        expr.keyValues().stream()
            .flatMap(
                keyValue ->
                    Stream.of(
                        keyValue.key().accept(this, context),
                        keyValue.value().accept(this, context)))
            .collect(Collectors.toList());
    // expr.getType() carries the nullability of the NestedMap itself
    RelDataType mapType = typeConverter.toCalcite(typeFactory, expr.getType());
    return rexBuilder.makeCall(mapType, SqlStdOperatorTable.MAP_VALUE_CONSTRUCTOR, args);
  }

  @Override
  public RexNode visit(Expression.IfThen expr, Context context) throws RuntimeException {
    // In Calcite, the arguments to the CASE operator are given as:
    //   <cond1> <value1> <cond2> <value2> ... <condN> <valueN> ... <else>
    Stream<RexNode> ifThenArgs =
        expr.ifClauses().stream()
            .flatMap(
                clause ->
                    Stream.of(
                        clause.condition().accept(this, context),
                        clause.then().accept(this, context)));
    Stream<RexNode> elseArg = Stream.of(expr.elseClause().accept(this, context));
    List<RexNode> args = Stream.concat(ifThenArgs, elseArg).collect(Collectors.toList());
    return rexBuilder.makeCall(SqlStdOperatorTable.CASE, args);
  }

  @Override
  public RexNode visit(Expression.Lambda expr, Context context) throws RuntimeException {
    List<RelDataType> parameterTypes =
        expr.parameters().fields().stream()
            .map(parameter -> typeConverter.toCalcite(typeFactory, parameter))
            .collect(Collectors.toList());
    List<RexLambdaRef> parameters =
        IntStream.range(0, parameterTypes.size())
            .mapToObj(i -> new RexLambdaRef(i, "p" + i, parameterTypes.get(i)))
            .collect(Collectors.toList());

    context.enterLambdaScope(parameterTypes);
    RexNode body;
    try {
      body = expr.body().accept(this, context);
    } finally {
      context.exitLambdaScope();
    }

    return rexBuilder.makeLambdaCall(body, parameters);
  }

  @Override
  public RexNode visit(Switch expr, Context context) throws RuntimeException {
    RexNode match = expr.match().accept(this, context);
    Stream<RexNode> caseThenArgs =
        expr.switchClauses().stream()
            .flatMap(
                clause ->
                    Stream.of(
                        rexBuilder.makeCall(
                            SqlStdOperatorTable.EQUALS,
                            match,
                            clause.condition().accept(this, context)),
                        clause.then().accept(this, context)));
    Stream<RexNode> defaultArg = Stream.of(expr.defaultClause().accept(this, context));
    List<RexNode> args = Stream.concat(caseThenArgs, defaultArg).collect(Collectors.toList());
    return rexBuilder.makeCall(SqlStdOperatorTable.CASE, args);
  }

  @Override
  public RexNode visit(Expression.ScalarFunctionInvocation expr, Context context)
      throws RuntimeException {
    SqlOperator operator =
        scalarFunctionConverter
            .getSqlOperatorFromSubstraitFunc(expr)
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        callConversionFailureMessage(
                            "scalar", expr.declaration().name(), expr.arguments())));

    List<FunctionArg> eArgs = scalarFunctionConverter.getExpressionArguments(expr);
    List<RexNode> args =
        IntStream.range(0, eArgs.size())
            .mapToObj(i -> eArgs.get(i).accept(expr.declaration(), i, this, context))
            .collect(Collectors.toList());

    RelDataType returnType = typeConverter.toCalcite(typeFactory, expr.outputType());
    RexNode rexCall =
        scalarFunctionConverter.createCall(expr, operator, args, returnType, rexBuilder);
    observeType(
        expr,
        TypeObservation.Source.SCALAR_FUNCTION,
        () -> rexBuilder.deriveReturnType(operator, args));
    return rexCall;
  }

  private void observeType(
      Expression expression,
      TypeObservation.Source source,
      Supplier<RelDataType> inferredTypeSupplier) {
    // The conversion result never depends on the independently inferred type, so when no observer
    // is installed skip Calcite's inference entirely.
    if (typeObserver == TypeObserver.NOOP) {
      return;
    }
    TypeObservation observation;
    RelDataType inferredType;
    try {
      inferredType = inferredTypeSupplier.get();
    } catch (RuntimeException inferenceFailure) {
      observation = TypeObservation.failure(source, expression, inferenceFailure);
      typeObserver.observe(observation);
      return;
    }
    observation = TypeObservation.success(source, expression, inferredType);
    typeObserver.observe(observation);
  }

  private String callConversionFailureMessage(
      String functionType, String name, List<FunctionArg> args) {
    return String.format(
        "Unable to convert %s function %s(%s).",
        functionType, name, args.stream().map(this::convert).collect(Collectors.joining(", ")));
  }

  @Override
  public RexNode visit(Expression.WindowFunctionInvocation expr, Context context)
      throws RuntimeException {
    SqlOperator operator =
        windowFunctionConverter
            .getSqlOperatorFromSubstraitFunc(expr.declaration().key(), expr.outputType())
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        callConversionFailureMessage(
                            "window", expr.declaration().name(), expr.arguments())));

    RelDataType outputType = typeConverter.toCalcite(typeFactory, expr.outputType());

    List<FunctionArg> eArgs = expr.arguments();
    List<RexNode> args =
        IntStream.range(0, eArgs.size())
            .mapToObj(i -> eArgs.get(i).accept(expr.declaration(), i, this, context))
            .collect(Collectors.toList());

    List<RexNode> partitionKeys =
        expr.partitionBy().stream().map(e -> e.accept(this, context)).collect(Collectors.toList());

    ImmutableList<RexFieldCollation> orderKeys =
        expr.sort().stream()
            .map(
                sf -> {
                  Expression.SortDirection sortDirection =
                      sf.direction()
                          .orElseThrow(
                              () ->
                                  new UnsupportedOperationException(
                                      "A sort field using a custom comparison function is not"
                                          + " supported"));
                  Set<SqlKind> direction = asSqlKind(sortDirection);
                  return new RexFieldCollation(sf.expr().accept(this, context), direction);
                })
            .collect(ImmutableList.toImmutableList());

    RexWindowBound lowerBound = ToRexWindowBound.lowerBound(this, context, expr.lowerBound());
    RexWindowBound upperBound = ToRexWindowBound.upperBound(this, context, expr.upperBound());

    boolean rowMode = isRowMode(expr);
    boolean distinct = isDistinct(expr);

    // For queries like: SELECT last_value() IGNORE NULLS OVER ...
    // Substrait has no mechanism to set this, so by default it is false
    boolean ignoreNulls = false;

    // These both control a rewrite rule within rexBuilder.makeOver that rewrites the given
    // expression into a case expression. These values are set as such to avoid this rewrite.
    boolean nullWhenCountZero = false;
    boolean allowPartial = true;

    RexNode rexOver =
        rexBuilder.makeOver(
            outputType,
            (SqlAggFunction) operator,
            args,
            partitionKeys,
            orderKeys,
            lowerBound,
            upperBound,
            rowMode,
            allowPartial,
            nullWhenCountZero,
            distinct,
            ignoreNulls);
    observeType(
        expr,
        TypeObservation.Source.WINDOW_FUNCTION,
        () -> operator.inferReturnType(windowBinding(operator, args, lowerBound, upperBound)));
    return rexOver;
  }

  /**
   * Builds the operand binding Calcite itself uses when inferring the return type of a windowed
   * aggregate.
   *
   * <p>{@link RexBuilder#deriveReturnType(SqlOperator, java.util.List)} binds the operands with a
   * plain {@link RexCallBinding}, whose {@link
   * org.apache.calcite.sql.SqlOperatorBinding#hasEmptyGroup()} is always {@code false}. Calcite's
   * validator instead derives that flag from the window bounds, so any return type strategy that
   * consults it (for example {@code ARG0_NULLABLE_IF_EMPTY} or {@code AGG_SUM}) widens its result
   * to nullable over a frame that may be empty. Binding without the flag would report a
   * non-nullable inferred type for such an operator, so a genuine nullability deviation would be
   * observed as a match.
   */
  private RexCallBinding windowBinding(
      SqlOperator operator,
      List<RexNode> operands,
      RexWindowBound lowerBound,
      RexWindowBound upperBound) {
    boolean emptyGroup = !SqlWindow.isAlwaysNonEmpty(lowerBound, upperBound);
    return new RexCallBinding(typeFactory, operator, operands, ImmutableList.of()) {
      @Override
      public boolean hasEmptyGroup() {
        return emptyGroup;
      }
    };
  }

  private Set<SqlKind> asSqlKind(Expression.SortDirection direction) {
    switch (direction) {
      case ASC_NULLS_FIRST:
        return Set.of(SqlKind.NULLS_FIRST);
      case ASC_NULLS_LAST:
        return Set.of(SqlKind.NULLS_LAST);
      case DESC_NULLS_FIRST:
        return Set.of(SqlKind.DESCENDING, SqlKind.NULLS_FIRST);
      case DESC_NULLS_LAST:
        return Set.of(SqlKind.DESCENDING, SqlKind.NULLS_LAST);
      case CLUSTERED:
        throw new IllegalArgumentException("SORT_DIRECTION_CLUSTERED is not supported");
      default:
        throw new IllegalArgumentException("Unsupported sort direction: " + direction);
    }
  }

  private boolean isRowMode(Expression.WindowFunctionInvocation expr) {
    Expression.WindowBoundsType boundsType = expr.boundsType();

    switch (boundsType) {
      case ROWS:
        return true;
      case RANGE:
        return false;
      case UNSPECIFIED:
        // Only valid when both bounds are Unbounded (enforced by WindowFunctionInvocation's
        // @Value.Check), so the frame spans the whole partition regardless of ROWS vs RANGE.
        return true;
      default:
        throw new IllegalArgumentException(
            "Unsupported window function bounds type: " + boundsType);
    }
  }

  private boolean isDistinct(Expression.WindowFunctionInvocation expr) {
    Expression.AggregationInvocation invocation = expr.invocation();

    switch (invocation) {
      case UNSPECIFIED:
      case ALL:
        return false;
      case DISTINCT:
        return true;
      default:
        throw new IllegalArgumentException("Unsupported window function invocation: " + invocation);
    }
  }

  @Override
  public RexNode visit(Expression.InPredicate expr, Context context) throws RuntimeException {
    List<RexNode> needles =
        expr.needles().stream().map(e -> e.accept(this, context)).collect(Collectors.toList());
    RelNode rel = expr.haystack().accept(relNodeConverter, context);
    return RexSubQuery.in(rel, ImmutableList.copyOf(needles));
  }

  private String convert(FunctionArg a) {
    String v;
    if (a instanceof EnumArg) {
      v = ((EnumArg) a).value().toString();
    } else if (a instanceof Expression) {
      v = ((Expression) a).getType().accept(new StringTypeVisitor());
    } else if (a instanceof Type) {
      v = ((Type) a).accept(new StringTypeVisitor());
    } else {
      throw new IllegalStateException("Unexpected value: " + a);
    }
    return v;
  }

  @Override
  public RexNode visit(Expression.Cast expr, Context context) throws RuntimeException {
    boolean safeCast = expr.failureBehavior() == FailureBehavior.RETURN_NULL;
    return rexBuilder.makeAbstractCast(
        typeConverter.toCalcite(typeFactory, expr.getType()),
        expr.input().accept(this, context),
        safeCast);
  }

  @Override
  public RexNode visit(FieldReference expr, Context context) throws RuntimeException {
    if (expr.isSimpleRootReference()) {
      final ReferenceSegment segment = expr.segments().get(0);

      final RexInputRef rexInputRef;
      if (segment instanceof FieldReference.StructField) {
        final FieldReference.StructField field = (FieldReference.StructField) segment;
        rexInputRef =
            new RexInputRef(field.offset(), typeConverter.toCalcite(typeFactory, expr.getType()));
        observeType(
            expr,
            TypeObservation.Source.FIELD_REFERENCE,
            () -> context.getInputFieldType(field.offset()));
      } else {
        throw new IllegalArgumentException("Unhandled type: " + segment);
      }

      return rexInputRef;
    } else if (expr.isOuterReference()) {
      if (expr.segments().size() > 1) {
        throw new UnsupportedOperationException(
            "Nested field access in outer references is not yet supported");
      }
      final ReferenceSegment segment = expr.segments().get(0);

      if (segment instanceof FieldReference.StructField) {
        final FieldReference.StructField field = (FieldReference.StructField) segment;

        // Resolve the id-based outer reference by anchor. Incoming offset-based (steps_out) plans
        // are normalized to the id-based form at the conversion boundary, so rel_reference is set.
        final int anchor = expr.outerReferenceRelReference().get();
        final RelDataType rowType = context.getAnchorRowType(anchor);
        final CorrelationId correlationId =
            context.correlationIdForAnchor(
                anchor, () -> relNodeConverter.getRelBuilder().getCluster().createCorrel());
        RexNode fieldAccess =
            rexBuilder.makeFieldAccess(
                rexBuilder.makeCorrel(rowType, correlationId), field.offset());
        observeType(expr, TypeObservation.Source.FIELD_REFERENCE, fieldAccess::getType);
        return fieldAccess;
      } else {
        throw new IllegalArgumentException("Unhandled type: " + segment);
      }
    } else if (expr.isLambdaParameterReference()) {
      if (expr.segments().size() > 1) {
        throw new UnsupportedOperationException(
            "Nested field access in lambda parameters is not yet supported");
      }
      // as of now calcite doesn't support nested lambda functions
      // https://github.com/substrait-io/substrait-java/issues/711
      int stepsOut = expr.lambdaParameterReferenceStepsOut().get();
      if (stepsOut != 0) {
        throw new UnsupportedOperationException(
            "Calcite does not support nested lambdas (stepsOut=" + stepsOut + ")");
      }

      final ReferenceSegment segment = expr.segments().get(0);
      if (segment instanceof FieldReference.StructField) {
        final FieldReference.StructField field = (FieldReference.StructField) segment;
        RelDataType calciteType = typeConverter.toCalcite(typeFactory, expr.getType());
        RexLambdaRef lambdaRef =
            new RexLambdaRef(field.offset(), "p" + field.offset(), calciteType);
        observeType(
            expr,
            TypeObservation.Source.FIELD_REFERENCE,
            () -> context.getLambdaParameterType(field.offset()));
        return lambdaRef;
      } else {
        throw new IllegalArgumentException("Unhandled type: " + segment);
      }
    }

    return visitFallback(expr, context);
  }

  @Override
  public RexNode visitFallback(Expression expr, Context context) {
    throw new UnsupportedOperationException(
        String.format(
            "Expression %s of type %s not handled by visitor type %s.",
            expr, expr.getClass().getCanonicalName(), this.getClass().getCanonicalName()));
  }

  @Override
  public RexNode visitExpr(
      SimpleExtension.Function fnDef, int argIdx, Expression e, Context context)
      throws RuntimeException {
    return e.accept(this, context);
  }

  @Override
  public RexNode visitType(SimpleExtension.Function fnDef, int argIdx, Type t, Context context)
      throws RuntimeException {
    throw new UnsupportedOperationException(
        String.format(
            "FunctionArg %s not handled by visitor type %s.",
            t, this.getClass().getCanonicalName()));
  }

  @Override
  public RexNode visitEnumArg(
      SimpleExtension.Function fnDef, int argIdx, EnumArg e, Context context)
      throws RuntimeException {

    return EnumConverter.toRex(rexBuilder, fnDef, argIdx, e)
        .orElseThrow(
            () ->
                new UnsupportedOperationException(
                    String.format(
                        "EnumArg(value=%s) not handled by visitor type %s.",
                        e.value(), this.getClass().getCanonicalName())));
  }

  @Override
  public RexNode visit(ScalarSubquery expr, Context context) throws RuntimeException {
    RelNode inputRelnode = expr.input().accept(relNodeConverter, context);
    return RexSubQuery.scalar(inputRelnode);
  }

  @Override
  public RexNode visit(SetPredicate expr, Context context) throws RuntimeException {
    RelNode inputRelnode = expr.tuples().accept(relNodeConverter, context);
    switch (expr.predicateOp()) {
      case PREDICATE_OP_EXISTS:
        return RexSubQuery.exists(inputRelnode);
      case PREDICATE_OP_UNIQUE:
        return RexSubQuery.unique(inputRelnode);
      case PREDICATE_OP_UNSPECIFIED:
      default:
        throw new UnsupportedOperationException(
            String.format(
                "Cannot handle SetPredicate when PredicateOp is %s.", expr.predicateOp().name()));
    }
  }

  @Override
  public RexNode visit(Expression.DynamicParameter expr, Context context) throws RuntimeException {
    RelDataType calciteType = typeConverter.toCalcite(typeFactory, expr.type());
    return rexBuilder.makeDynamicParam(calciteType, expr.parameterReference());
  }

  @Override
  public RexNode visit(Expression.CurrentTimestamp expr, Context context) throws RuntimeException {
    // Substrait current_timestamp is a precision_timestamp_tz, so force the return type to the
    // corresponding Calcite TIMESTAMP_WITH_LOCAL_TIME_ZONE(precision); Calcite's CURRENT_TIMESTAMP
    // operator would otherwise infer a plain (timezone-less) TIMESTAMP.
    RelDataType returnType = typeConverter.toCalcite(typeFactory, expr.getType());
    return rexBuilder.makeCall(
        returnType, SqlStdOperatorTable.CURRENT_TIMESTAMP, Collections.emptyList());
  }

  @Override
  public RexNode visit(Expression.CurrentDate expr, Context context) throws RuntimeException {
    RelDataType returnType = typeConverter.toCalcite(typeFactory, expr.getType());
    return rexBuilder.makeCall(
        returnType, SqlStdOperatorTable.CURRENT_DATE, Collections.emptyList());
  }

  @Override
  public RexNode visit(Expression.CurrentTimezone expr, Context context) throws RuntimeException {
    // Calcite has no built-in session-timezone operator; use the Substrait-specific niladic
    // CurrentTimezoneFunction, forcing the (required) string return type.
    RelDataType returnType = typeConverter.toCalcite(typeFactory, expr.getType());
    return rexBuilder.makeCall(
        returnType, CurrentTimezoneFunction.INSTANCE, Collections.emptyList());
  }

  static class ToRexWindowBound
      implements WindowBound.WindowBoundVisitor<RexWindowBound, RuntimeException> {

    private final Context context;
    private final ExpressionRexConverter converter;
    private final RexWindowBound unboundedVariant;

    static RexWindowBound lowerBound(
        ExpressionRexConverter converter, Context context, WindowBound bound) {
      // per the spec, unbounded on the lower bound means the start of the partition
      // thus UNBOUNDED_PRECEDING should be used when bound is unbounded
      return bound.accept(
          new ToRexWindowBound(converter, context, RexWindowBounds.UNBOUNDED_PRECEDING));
    }

    static RexWindowBound upperBound(
        ExpressionRexConverter converter, Context context, WindowBound bound) {
      // per the spec, unbounded on the upper bound means the end of the partition
      // thus UNBOUNDED_FOLLOWING should be used when bound is unbounded
      return bound.accept(
          new ToRexWindowBound(converter, context, RexWindowBounds.UNBOUNDED_FOLLOWING));
    }

    private ToRexWindowBound(
        ExpressionRexConverter converter, Context context, RexWindowBound unboundedVariant) {
      this.converter = converter;
      this.context = context;
      this.unboundedVariant = unboundedVariant;
    }

    @Override
    public RexWindowBound visit(WindowBound.Preceding preceding) {
      return RexWindowBounds.preceding(preceding.offset().accept(converter, context));
    }

    @Override
    public RexWindowBound visit(WindowBound.Following following) {
      return RexWindowBounds.following(following.offset().accept(converter, context));
    }

    @Override
    public RexWindowBound visit(WindowBound.CurrentRow currentRow) {
      return RexWindowBounds.CURRENT_ROW;
    }

    @Override
    public RexWindowBound visit(WindowBound.Unbounded unbounded) {
      return unboundedVariant;
    }
  }

  /**
   * Helper method to create a Calcite ROW expression for encoding UDT struct literals.
   *
   * <p>Used specifically for {@link Expression.UserDefinedStructLiteral} where the struct is just
   * the encoding representation of the UDT value. The ROW is never nullable because it's just the
   * encoding - nullability is carried by the REINTERPRET target UDT type.
   *
   * <p>For regular {@link Expression.StructLiteral}, use the struct's own type via {@code
   * expr.getType()} instead.
   */
  private RexNode toStructEncoding(List<? extends Expression.Literal> fields, Context context) {
    List<RexNode> fieldNodes =
        fields.stream().map(f -> f.accept(this, context)).collect(Collectors.toList());

    // Note: Field names ("field0", "field1", etc.) are dummy values required by Calcite's ROW
    // type. These names are discarded during roundtrip conversion back to Substrait, as Substrait
    // struct literals are position-based and only the field values are preserved.
    //
    // The ROW type is never nullable because it's just encoding for the UDT. Field nullability
    // comes from individual field types.
    RelDataTypeFactory.Builder rowBuilder = typeFactory.builder();
    IntStream.range(0, fields.size())
        .forEach(
            i -> {
              RelDataType fieldType = typeConverter.toCalcite(typeFactory, fields.get(i).getType());
              rowBuilder.add("field" + i, fieldType);
            });

    return rexBuilder.makeCall(rowBuilder.build(), SqlStdOperatorTable.ROW, fieldNodes);
  }
}
