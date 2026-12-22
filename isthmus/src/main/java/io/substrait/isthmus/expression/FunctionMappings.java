package io.substrait.isthmus.expression;

import com.google.common.collect.ImmutableList;
import io.substrait.isthmus.AggregateFunctions;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlBasicFunction;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOperatorBinding;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * Defines static mappings between Calcite {@link SqlOperator} signatures and Substrait base
 * function names, including scalar, aggregate, and window function signatures.
 *
 * <p>Also provides type-based resolvers to disambiguate operators by output type.
 */
public class FunctionMappings {

  /** The transform:list_func function; applies a lambda to each element of an array. */
  public static final SqlFunction TRANSFORM =
      SqlBasicFunction.create(
          "transform",
          opBinding -> opBinding.getTypeFactory().createArrayType(opBinding.getOperandType(1), -1),
          OperandTypes.family(SqlTypeFamily.ARRAY, SqlTypeFamily.ANY));

  /** The filter:list_func function; filters elements of an array using a predicate lambda. */
  public static final SqlFunction FILTER =
      SqlBasicFunction.create(
          "filter",
          opBinding -> opBinding.getOperandType(0),
          OperandTypes.family(SqlTypeFamily.ARRAY, SqlTypeFamily.ANY));

  /** The any_match:list_func function; returns true if any element matches the predicate. */
  public static final SqlFunction ANY_MATCH =
      SqlBasicFunction.create(
          "any_match",
          opBinding -> opBinding.getTypeFactory().createSqlType(SqlTypeName.BOOLEAN),
          OperandTypes.family(SqlTypeFamily.ARRAY, SqlTypeFamily.ANY));

  /** The all_match:list_func function; returns true if all elements match the predicate. */
  public static final SqlFunction ALL_MATCH =
      SqlBasicFunction.create(
          "all_match",
          opBinding -> opBinding.getTypeFactory().createSqlType(SqlTypeName.BOOLEAN),
          OperandTypes.family(SqlTypeFamily.ARRAY, SqlTypeFamily.ANY));

  /**
   * The {@code RIGHTSHIFT(value, shift)} function. Calcite provides {@link
   * SqlStdOperatorTable#LEFTSHIFT} (and the {@code <<} operator {@link
   * SqlStdOperatorTable#BIT_LEFT_SHIFT}) but has no right-shift counterpart, so Isthmus defines one
   * to map to the Substrait {@code shift_right} function.
   */
  public static final SqlFunction RIGHTSHIFT =
      SqlBasicFunction.create(
          "RIGHTSHIFT",
          ReturnTypes.ARG0_NULLABLE,
          OperandTypes.family(SqlTypeFamily.INTEGER, SqlTypeFamily.INTEGER));

  /**
   * The {@code REVERSE(string)} function. Calcite's own is {@link SqlLibraryOperators#REVERSE},
   * whose {@code ARG0_NULLABLE_VARYING} return widens a {@code CHAR} to {@code VARCHAR}, where the
   * Substrait declaration says {@code fixedchar<L1>}. Its name also collides with the Spark library
   * operator Calcite likewise calls {@code REVERSE}, which leaves neither candidate reachable once
   * both libraries are enabled. Isthmus defines its own to keep the declared return and the name.
   *
   * <p>Calcite's Enumerable convention cannot execute this operator because it has no {@code
   * RexImpTable} implementor, unlike the library operator it replaces. It is used to preserve
   * conversion semantics and operator identity.
   */
  public static final SqlFunction REVERSE =
      SqlBasicFunction.create(
          "REVERSE", ReturnTypes.ARG0_NULLABLE, OperandTypes.CHARACTER, SqlFunctionCategory.STRING);

  /**
   * The {@code CONTAINS(input, substring)} function, the target of the Substrait {@code contains}
   * function: whether {@code input} contains {@code substring}, case-sensitively. Calcite's nearest
   * operator, {@link SqlLibraryOperators#CONTAINS_SUBSTR}, normalizes and case-folds both arguments
   * and searches only the values of an input that parses as JSON, so Isthmus defines its own.
   *
   * <p>Calcite's Enumerable convention cannot execute this operator because it has no {@code
   * RexImpTable} implementor. A Substrait {@code contains} call therefore converts to the
   * executable {@code POSITION(substring IN input) > 0} instead. The operator is not registered for
   * SQL parsing: in Calcite SQL, {@code CONTAINS} is a reserved word for the period predicate
   * {@link SqlStdOperatorTable#CONTAINS}.
   */
  public static final SqlFunction CONTAINS =
      SqlBasicFunction.create(
          "CONTAINS",
          ReturnTypes.BOOLEAN_NULLABLE,
          OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.CHARACTER),
          SqlFunctionCategory.STRING);

  /**
   * The Substrait datetime subtraction function.
   *
   * <p>Calcite's datetime subtraction operators either infer their return type from a third
   * interval qualifier operand or return the first operand type. Neither matches Substrait's
   * two-operand {@code date - interval_day}, whose result is a precision timestamp. This distinct
   * operator keeps Calcite from treating those incompatible operators as equal.
   *
   * <p>Calcite's Enumerable convention cannot execute this custom operator because it has no {@code
   * RexImpTable} implementor. It is currently used to preserve conversion semantics and operator
   * identity.
   */
  public static final SqlFunction DATETIME_SUBTRACT = new DatetimeSubtractionFunction();

  /** Scalar function mappings. */
  public static final ImmutableList<Sig> SCALAR_SIGS =
      ImmutableList.<Sig>builder()
          .add(
              s(SqlStdOperatorTable.PLUS, "add"),
              s(SqlStdOperatorTable.MINUS, "subtract"),
              s(SqlStdOperatorTable.UNARY_MINUS, "negate"),
              s(SqlStdOperatorTable.MULTIPLY, "multiply"),
              s(SqlStdOperatorTable.DIVIDE, "divide"),
              s(SqlStdOperatorTable.ABS, "abs"),
              s(SqlStdOperatorTable.MOD, "modulus"),
              s(SqlStdOperatorTable.POWER, "power"),
              s(SqlStdOperatorTable.EXP, "exp"),
              s(SqlStdOperatorTable.SIN, "sin"),
              s(SqlStdOperatorTable.COS, "cos"),
              s(SqlStdOperatorTable.TAN, "tan"),
              s(SqlStdOperatorTable.ASIN, "asin"),
              s(SqlStdOperatorTable.ACOS, "acos"),
              s(SqlStdOperatorTable.ATAN, "atan"),
              s(SqlStdOperatorTable.ATAN2, "atan2"),
              s(SqlStdOperatorTable.SIGN, "sign"),
              s(SqlStdOperatorTable.LOG10, "log10"),
              s(SqlStdOperatorTable.LN, "ln"),
              s(SqlStdOperatorTable.AND),
              s(SqlStdOperatorTable.OR),
              s(SqlStdOperatorTable.NOT),
              s(SqlStdOperatorTable.LESS_THAN, "lt"),
              s(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, "lte"),
              s(SqlStdOperatorTable.GREATER_THAN, "gt"),
              s(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, "gte"),
              s(SqlStdOperatorTable.EQUALS, "equal"),
              s(SqlStdOperatorTable.BIT_XOR, "xor"),
              s(SqlStdOperatorTable.IS_NULL, "is_null"),
              s(SqlStdOperatorTable.IS_NOT_NULL, "is_not_null"),
              s(SqlStdOperatorTable.NOT_EQUALS, "not_equal"),
              s(DATETIME_SUBTRACT, "subtract"),
              s(SqlStdOperatorTable.DATETIME_PLUS, "add"),
              s(SqlStdOperatorTable.EXTRACT, "extract"),
              s(SqlStdOperatorTable.CEIL, "ceil"),
              s(SqlStdOperatorTable.FLOOR, "floor"),
              s(SqlStdOperatorTable.ROUND, "round"),
              s(SqlStdOperatorTable.LIKE),
              s(SqlStdOperatorTable.REPLACE, "replace"),
              s(SqlStdOperatorTable.SUBSTRING, "substring"),
              s(SqlLibraryOperators.CONCAT_FUNCTION, "concat"),
              s(SqlStdOperatorTable.CHAR_LENGTH, "char_length"),
              s(SqlStdOperatorTable.LOWER, "lower"),
              s(SqlStdOperatorTable.UPPER, "upper"),
              s(SqlStdOperatorTable.INITCAP, "initcap"),
              s(REVERSE, "reverse"),
              s(SqlStdOperatorTable.BETWEEN),
              s(SqlStdOperatorTable.IS_NOT_DISTINCT_FROM, "is_not_distinct_from"),
              s(SqlStdOperatorTable.COALESCE, "coalesce"),
              s(SqlStdOperatorTable.TRIM, "trim"),
              s(SqlStdOperatorTable.TRIM, "ltrim"),
              s(SqlStdOperatorTable.TRIM, "rtrim"),
              s(SqlStdOperatorTable.SQRT, "sqrt"),
              s(SqlLibraryOperators.SINH, "sinh"),
              s(SqlLibraryOperators.TANH, "tanh"),
              s(SqlLibraryOperators.COSH, "cosh"),
              s(SqlLibraryOperators.ASINH, "asinh"),
              s(SqlLibraryOperators.ATANH, "atanh"),
              s(SqlLibraryOperators.ACOSH, "acosh"),
              s(SqlStdOperatorTable.BITNOT, "bitwise_not"),
              s(SqlStdOperatorTable.BITOR, "bitwise_or"),
              s(SqlStdOperatorTable.BITAND, "bitwise_and"),
              s(SqlStdOperatorTable.BITXOR, "bitwise_xor"),
              s(SqlStdOperatorTable.RADIANS, "radians"),
              s(SqlStdOperatorTable.DEGREES, "degrees"),
              s(SqlLibraryOperators.FACTORIAL, "factorial"),
              s(SqlStdOperatorTable.IS_TRUE, "is_true"),
              s(SqlStdOperatorTable.IS_FALSE, "is_false"),
              s(SqlStdOperatorTable.IS_NOT_TRUE, "is_not_true"),
              s(SqlStdOperatorTable.IS_NOT_FALSE, "is_not_false"),
              s(SqlStdOperatorTable.IS_DISTINCT_FROM, "is_distinct_from"),
              s(SqlLibraryOperators.LOG2, "log2"),
              s(SqlLibraryOperators.LEAST, "least"),
              s(SqlLibraryOperators.GREATEST, "greatest"),
              s(SqlStdOperatorTable.BIT_LEFT_SHIFT, "shift_left"),
              s(SqlStdOperatorTable.LEFTSHIFT, "shift_left"),
              s(RIGHTSHIFT, "shift_right"),
              s(SqlLibraryOperators.STARTS_WITH, "starts_with"),
              s(SqlLibraryOperators.ENDS_WITH, "ends_with"),
              s(CONTAINS, "contains"),
              s(SqlStdOperatorTable.POSITION, "strpos"),
              s(SqlLibraryOperators.LEFT, "left"),
              s(SqlLibraryOperators.RIGHT, "right"),
              s(SqlLibraryOperators.LPAD, "lpad"),
              s(SqlLibraryOperators.RPAD, "rpad"),
              s(SqlLibraryOperators.PARSE_TIME, "strptime_time"),
              s(SqlLibraryOperators.PARSE_TIMESTAMP, "strptime_timestamp"),
              s(SqlLibraryOperators.PARSE_DATE, "strptime_date"),
              s(TRANSFORM, "transform"),
              s(FILTER, "filter"),
              s(ANY_MATCH, "any_match"),
              s(ALL_MATCH, "all_match"))
          .build();

  /** Aggregate operator signatures mapped to Substrait function names. */
  public static final ImmutableList<Sig> AGGREGATE_SIGS =
      ImmutableList.<Sig>builder()
          .add(
              s(AggregateFunctions.MIN, "min"),
              s(AggregateFunctions.MAX, "max"),
              s(AggregateFunctions.SUM, "sum"),
              s(AggregateFunctions.SUM0, "sum0"),
              s(SqlStdOperatorTable.COUNT, "count"),
              s(SqlStdOperatorTable.APPROX_COUNT_DISTINCT, "approx_count_distinct"),
              s(AggregateFunctions.AVG, "avg"),
              /*
               * Substrait std_dev and variance functions use a leading 'distribution' enum
               * argument (SAMPLE or POPULATION) to distinguish between population and sample
               * variants. AggregateFunctionConverter synthesizes that argument based on the SqlKind.
               *
               * Note: Standard Calcite operators (SqlStdOperatorTable.STDDEV_SAMP, etc.) are
               * automatically converted to these Substrait variants via toSubstraitAggVariant().
               */
              s(AggregateFunctions.STDDEV_POP, "std_dev"),
              s(AggregateFunctions.STDDEV_SAMP, "std_dev"),
              s(AggregateFunctions.VAR_POP, "variance"),
              s(AggregateFunctions.VAR_SAMP, "variance"))
          .build();

  /** Window function signatures (including supported aggregates) mapped to Substrait names. */
  public static final ImmutableList<Sig> WINDOW_SIGS =
      ImmutableList.<Sig>builder()
          .add(
              s(SqlStdOperatorTable.ROW_NUMBER, "row_number"),
              s(SqlStdOperatorTable.LAG, "lag"),
              s(SqlStdOperatorTable.LEAD, "lead"),
              s(SqlStdOperatorTable.RANK, "rank"),
              s(SqlStdOperatorTable.DENSE_RANK, "dense_rank"),
              s(SqlStdOperatorTable.PERCENT_RANK, "percent_rank"),
              s(SqlStdOperatorTable.CUME_DIST, "cume_dist"),
              s(SqlStdOperatorTable.NTILE, "ntile"),
              s(SqlStdOperatorTable.FIRST_VALUE, "first_value"),
              s(SqlStdOperatorTable.LAST_VALUE, "last_value"),
              s(SqlStdOperatorTable.NTH_VALUE, "nth_value"))
          // Aggregate Functions can be used in Windows
          .addAll(AGGREGATE_SIGS)
          .build();

  /** Type-based resolvers to disambiguate Calcite operators by expected output type. */
  public static final Map<SqlOperator, TypeBasedResolver> OPERATOR_RESOLVER =
      Map.of(
          SqlStdOperatorTable.PLUS,
          resolver(
              SqlStdOperatorTable.PLUS, Set.of("i8", "i16", "i32", "i64", "fp32", "fp64", "dec")),
          SqlStdOperatorTable.DATETIME_PLUS,
          resolver(SqlStdOperatorTable.DATETIME_PLUS, Set.of("date", "ts", "tstz", "pts", "ptstz")),
          SqlStdOperatorTable.MINUS,
          resolver(
              SqlStdOperatorTable.MINUS, Set.of("i8", "i16", "i32", "i64", "fp32", "fp64", "dec")),
          DATETIME_SUBTRACT,
          resolver(DATETIME_SUBTRACT, Set.of("date", "ts", "tstz", "pts", "ptstz")),
          SqlStdOperatorTable.BIT_LEFT_SHIFT,
          resolver(SqlStdOperatorTable.BIT_LEFT_SHIFT, Set.of("i8", "i16", "i32", "i64")));

  private static RelDataType inferDatetimeSubtractType(SqlOperatorBinding binding) {
    RelDataType datetimeType = binding.getOperandType(0);
    RelDataType intervalType = binding.getOperandType(1);
    RelDataTypeFactory typeFactory = binding.getTypeFactory();

    RelDataType resultType = datetimeType;
    if (datetimeType.getSqlTypeName() == SqlTypeName.DATE
        && intervalType.getFamily() == SqlTypeFamily.INTERVAL_DAY_TIME) {
      // The spec declares subtract(date, interval_day<P>) -> precision_timestamp<P> (spec
      // v0.101.0), and the interval operand carries P as its fractional-second scale. The result
      // is capped at the timestamp maximum, which now agrees with the interval one at 9, so an
      // interval_day<9> yields precision_timestamp<9> as the spec declares.
      int precision =
          Math.max(
              0,
              Math.min(
                  intervalType.getScale(),
                  typeFactory.getTypeSystem().getMaxPrecision(SqlTypeName.TIMESTAMP)));
      resultType = typeFactory.createSqlType(SqlTypeName.TIMESTAMP, precision);
    }

    boolean nullable = false;
    for (int i = 0; i < binding.getOperandCount(); i++) {
      nullable |= binding.getOperandType(i).isNullable();
    }
    return typeFactory.createTypeWithNullability(resultType, nullable);
  }

  private static final class DatetimeSubtractionFunction extends SqlFunction {
    private DatetimeSubtractionFunction() {
      super(
          "DATETIME_SUBTRACT",
          SqlKind.OTHER_FUNCTION,
          FunctionMappings::inferDatetimeSubtractType,
          null,
          OperandTypes.or(
              OperandTypes.DATETIME_INTERVAL,
              OperandTypes.sequence(
                  "DATETIME_SUBTRACT(<DATETIME>, <INTERVAL>, <CHARACTER>)",
                  OperandTypes.DATETIME,
                  OperandTypes.INTERVAL,
                  OperandTypes.CHARACTER)),
          SqlFunctionCategory.TIMEDATE);
    }

    @Override
    public void unparse(SqlWriter writer, SqlCall call, int leftPrec, int rightPrec) {
      if (call.operandCount() > 2) {
        // unparseSqlDatetimeArithmetic treats the third operand as an interval qualifier and
        // writes it after the closing parenthesis. Substrait uses it as a timezone argument.
        super.unparse(writer, call, leftPrec, rightPrec);
        return;
      }
      writer
          .getDialect()
          .unparseSqlDatetimeArithmetic(writer, call, SqlKind.MINUS, leftPrec, rightPrec);
    }
  }

  /**
   * Creates a signature mapping entry.
   *
   * @param operator the Calcite operator
   * @param substraitName the Substrait canonical function name
   * @return a {@link Sig} instance
   */
  public static Sig s(SqlOperator operator, String substraitName) {
    return new Sig(operator, substraitName.toLowerCase(Locale.ROOT));
  }

  /**
   * Creates a signature mapping entry using the operator's own (lowercased) name.
   *
   * @param operator the Calcite operator
   * @return a {@link Sig} instance
   */
  public static Sig s(SqlOperator operator) {
    return s(operator, operator.getName().toLowerCase(Locale.ROOT));
  }

  /** Simple signature tuple of operator to Substrait name. */
  public static class Sig {

    /** SqlOperator. */
    public final SqlOperator operator;

    /** Substrait Function Name. */
    public final String name;

    /**
     * Constructs a signature entry.
     *
     * @param operator the Calcite operator
     * @param name the Substrait function name
     */
    public Sig(final SqlOperator operator, final String name) {
      this.operator = operator;
      this.name = name;
    }

    /**
     * Returns the Substrait function name.
     *
     * @return the Substrait name
     */
    public String name() {
      return name;
    }

    /**
     * Returns the Calcite operator.
     *
     * @return the operator
     */
    public SqlOperator operator() {
      return operator;
    }
  }

  /**
   * Creates a type-based resolver for an operator.
   *
   * @param operator the Calcite operator
   * @param outTypes the set of allowed output type strings (Substrait)
   * @return a {@link TypeBasedResolver}
   */
  public static TypeBasedResolver resolver(SqlOperator operator, Set<String> outTypes) {
    return new TypeBasedResolver(operator, outTypes);
  }

  /** Disambiguates operators based on expected output type strings. */
  public static class TypeBasedResolver {

    /** SqlOperator. */
    public final SqlOperator operator;

    /** Allowed output types. */
    public final Set<String> types;

    /**
     * Constructs a resolver.
     *
     * @param operator the Calcite operator
     * @param types allowed output type strings
     */
    public TypeBasedResolver(final SqlOperator operator, final Set<String> types) {
      this.operator = operator;
      this.types = types;
    }

    /**
     * Returns the operator this resolver applies to.
     *
     * @return the operator
     */
    public SqlOperator operator() {
      return operator;
    }

    /**
     * Returns the allowed output type strings.
     *
     * @return set of type strings
     */
    public Set<String> types() {
      return types;
    }
  }
}
