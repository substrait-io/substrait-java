package io.substrait.isthmus.expression;

import io.substrait.expression.EnumArg;
import io.substrait.expression.StatisticalDistribution;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension;
import io.substrait.extension.SimpleExtension.Argument;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlTrimFunction;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * Encapsulate mapping Calcite Enums {@link EnumArg EnumArg} mapping.
 *
 * <ul>
 *   <li>Add the calcite {@link Enum} to {@link EnumConverter#calciteEnumMap calciteEnumMap}.
 *       Substrait Enum represented by {ArgAnchor}
 *   <li>Add logic to {@link EnumConverter#constructValue constructValue} to construct the {@link
 *       Enum} instance
 * </ul>
 */
public class EnumConverter {

  private static final Map<ArgAnchor, Class<? extends Enum<?>>> calciteEnumMap = new HashMap<>();

  /**
   * Substrait extract components mapped to a Calcite {@link TimeUnitRange} of another name. Every
   * other component is looked up in Calcite by its Substrait name.
   */
  private static final Map<String, TimeUnitRange> RENAMED_EXTRACT_COMPONENTS =
      Map.of("ISO_YEAR", TimeUnitRange.ISOYEAR, "UNIX_TIME", TimeUnitRange.EPOCH);

  private static final Map<TimeUnitRange, String> RENAMED_TIME_UNITS =
      RENAMED_EXTRACT_COMPONENTS.entrySet().stream()
          .collect(Collectors.toUnmodifiableMap(Map.Entry::getValue, Map.Entry::getKey));

  static {
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_DATETIME, "extract:req_pt", 0),
        TimeUnitRange.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_DATETIME, "extract:req_pts", 0),
        TimeUnitRange.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_DATETIME, "extract:req_ptstz_str", 0),
        TimeUnitRange.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_DATETIME, "extract:req_date", 0),
        TimeUnitRange.class);

    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_STRING, "trim:vchar_vchar", 0),
        SqlTrimFunction.Flag.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_STRING, "trim:str_str", 0),
        SqlTrimFunction.Flag.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_STRING, "ltrim:vchar_vchar", 0),
        SqlTrimFunction.Flag.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_STRING, "ltrim:str_str", 0),
        SqlTrimFunction.Flag.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_STRING, "rtrim:vchar_vchar", 0),
        SqlTrimFunction.Flag.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_STRING, "rtrim:str_str", 0),
        SqlTrimFunction.Flag.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_DATETIME, "extract:req_req_date", 0),
        TimeUnitRange.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_DATETIME, "extract:req_req_date", 1),
        ExtractIndexing.class);

    // std_dev and variance carry the SAMPLE/POPULATION distinction as a leading enum argument.
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_ARITHMETIC, "std_dev:req_fp32", 0),
        StatisticalDistribution.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_ARITHMETIC, "std_dev:req_fp64", 0),
        StatisticalDistribution.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_ARITHMETIC, "variance:req_fp32", 0),
        StatisticalDistribution.class);
    calciteEnumMap.put(
        argAnchor(DefaultExtensionCatalog.FUNCTIONS_ARITHMETIC, "variance:req_fp64", 0),
        StatisticalDistribution.class);
  }

  private static TimeUnitRange toTimeUnitRange(String component) {
    TimeUnitRange renamed = RENAMED_EXTRACT_COMPONENTS.get(component);
    if (renamed != null) {
      return renamed;
    }
    try {
      return TimeUnitRange.valueOf(component);
    } catch (IllegalArgumentException e) {
      throw new UnsupportedOperationException(
          String.format(
              "Extract component %s has no Calcite TimeUnitRange of that name", component),
          e);
    }
  }

  private static String toSubstraitOption(Enum<?> value) {
    return RENAMED_TIME_UNITS.getOrDefault(value, value.name());
  }

  private static Optional<Enum<?>> constructValue(
      Class<? extends Enum<?>> cls, Supplier<Optional<String>> option) {
    if (cls.isAssignableFrom(TimeUnitRange.class)) {
      return option.get().map(EnumConverter::toTimeUnitRange);
    }

    if (cls.isAssignableFrom(SqlTrimFunction.Flag.class)) {
      return option.get().map(SqlTrimFunction.Flag::valueOf);
    }

    if (cls.isAssignableFrom(StatisticalDistribution.class)) {
      return option.get().map(StatisticalDistribution::valueOf);
    }

    // ExtractIndexing does not need to be converted here. Calcite
    // doesn't have the concept of the indexing. It's date
    // functions are all indexed from 1

    return Optional.empty();
  }

  static Optional<RexLiteral> toRex(
      RexBuilder rexBuilder, SimpleExtension.Function fnDef, int argIdx, EnumArg e) {
    ArgAnchor aAnch = argAnchor(fnDef, argIdx);
    Optional<Class<? extends Enum<?>>> v =
        Optional.ofNullable(calciteEnumMap.getOrDefault(aAnch, null));

    Supplier<Optional<String>> sOptionVal =
        () -> {
          if (e.value().isPresent()) {
            return Optional.of(e.value().get());
          } else {
            return findEnumArg(fnDef, aAnch).map(ea -> ea.options().get(0));
          }
        };

    return v.flatMap(cls -> constructValue(cls, sOptionVal)).map(en -> rexBuilder.makeFlag(en));
  }

  private static Optional<SimpleExtension.EnumArgument> findEnumArg(
      SimpleExtension.Function function, ArgAnchor enumAnchor) {

    if (enumAnchor.fn == function.getAnchor()) {
      return Optional.empty();
    } else {

      List<Argument> args = function.args();
      if (args.size() <= enumAnchor.argIdx) {
        return Optional.empty();
      }
      Argument arg = args.get(enumAnchor.argIdx);
      if (arg instanceof SimpleExtension.EnumArgument) {
        return Optional.of((SimpleExtension.EnumArgument) arg);
      } else {
        return Optional.empty();
      }
    }
  }

  static Optional<EnumArg> fromRex(
      SimpleExtension.Function function, RexLiteral literal, int argIdx) {
    switch (literal.getType().getSqlTypeName()) {
      case SYMBOL:
        {
          Object v = literal.getValue();
          if (!literal.isNull() && (v instanceof Enum)) {
            Enum<?> value = (Enum<?>) v;
            ArgAnchor enumAnchor = argAnchor(function, argIdx);
            return findEnumArg(function, enumAnchor)
                .map(ea -> EnumArg.of(ea, toSubstraitOption(value)));
          }

          return Optional.empty();
        }
      default:
        return Optional.empty();
    }
  }

  static boolean canConvert(Enum<?> value) {
    return value != null && calciteEnumMap.containsValue(value.getClass());
  }

  static boolean isEnumValue(RexNode value) {
    return value instanceof RexLiteral && value.getType().getSqlTypeName() == SqlTypeName.SYMBOL;
  }

  private static class ArgAnchor {
    public final SimpleExtension.FunctionAnchor fn;
    public final int argIdx;

    public ArgAnchor(final SimpleExtension.FunctionAnchor fn, final int argIdx) {
      this.fn = fn;
      this.argIdx = argIdx;
    }

    @Override
    public int hashCode() {
      return Objects.hash(fn, argIdx);
    }

    @Override
    public boolean equals(Object obj) {
      if (this == obj) {
        return true;
      }
      if (!(obj instanceof ArgAnchor)) {
        return false;
      }
      ArgAnchor other = (ArgAnchor) obj;
      return Objects.equals(fn, other.fn) && argIdx == other.argIdx;
    }
  }

  private static ArgAnchor argAnchor(String fnNS, String fnSig, int argIdx) {
    return new ArgAnchor(SimpleExtension.FunctionAnchor.of(fnNS, fnSig), argIdx);
  }

  private static ArgAnchor argAnchor(SimpleExtension.Function fnDef, int argIdx) {
    return new ArgAnchor(
        SimpleExtension.FunctionAnchor.of(fnDef.getAnchor().urn(), fnDef.getAnchor().key()),
        argIdx);
  }
}
