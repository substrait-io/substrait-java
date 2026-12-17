package io.substrait.isthmus.expression;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Multimap;
import com.google.common.collect.Multimaps;
import com.google.common.collect.Streams;
import io.substrait.expression.EnumArg;
import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.expression.FunctionArg;
import io.substrait.expression.StatisticalDistribution;
import io.substrait.extension.ResolvedArgument;
import io.substrait.extension.SimpleExtension;
import io.substrait.extension.SimpleExtension.Argument;
import io.substrait.function.ParameterizedType;
import io.substrait.function.ToTypeString;
import io.substrait.function.TypeExpression;
import io.substrait.isthmus.TypeConverter;
import io.substrait.isthmus.Utils;
import io.substrait.isthmus.expression.FunctionMappings.Sig;
import io.substrait.type.Type;
import io.substrait.type.TypeCreator;
import io.substrait.type.TypeExpressionEvaluator;
import io.substrait.util.Util;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Abstract base class for converting between Calcite {@link SqlOperator}s and Substrait function
 * invocations.
 *
 * <ul>
 *   <li><b>Calcite → Substrait:</b> Subclasses implement {@code convert()} methods to convert
 *       Calcite calls to Substrait function invocations
 *   <li><b>Substrait → Calcite:</b> {@link #getSqlOperatorFromSubstraitFunc} converts Substrait
 *       function keys to Calcite {@link SqlOperator}s
 * </ul>
 *
 * <p>When multiple functions with the same name and signature are passed into the constructor, a
 * <b>last-wins precedence strategy</b> is used for resolution. The last function in the input list
 * takes precedence during Calcite to Substrait conversion.
 *
 * @param <F> function variant type (e.g., ScalarFunctionVariant, AggregateFunctionVariant)
 * @param <T> return type produced when binding Substrait invocations
 * @param <C> generic call wrapper exposing operands and type
 */
public abstract class FunctionConverter<
    F extends SimpleExtension.Function, T, C extends FunctionConverter.GenericCall> {

  private static final Logger LOGGER = LoggerFactory.getLogger(FunctionConverter.class);

  /**
   * Maps Calcite {@link SqlOperator}s to {@link FunctionFinder}s for signature-based matching. Used
   * to locate Substrait functions based on Calcite calls and operand shapes.
   */
  protected final Map<SqlOperator, FunctionFinder> signatures;

  /** Calcite {@link RelDataTypeFactory} used for creating and inspecting relational types. */
  protected final RelDataTypeFactory typeFactory;

  /** Converter handling Substrait ↔ Calcite type mappings and nullability rules. */
  protected final TypeConverter typeConverter;

  /**
   * Calcite {@link org.apache.calcite.rex.RexBuilder} for constructing {@link
   * org.apache.calcite.rex.RexNode}s.
   */
  protected final RexBuilder rexBuilder;

  /**
   * Multimap from Substrait function key (e.g., canonical name) to Calcite {@link SqlOperator}s.
   * Enables reverse lookup when converting Substrait function invocations to Calcite operators.
   */
  protected final Multimap<String, SqlOperator> substraitFuncKeyToSqlOperatorMap;

  /**
   * Creates a converter with the given functions.
   *
   * <p>If there are multiple functions provided with the same name and signature (e.g., from
   * different extension URNs), the last one in the list will be given precedence during Calcite to
   * Substrait conversion.
   *
   * @param functions function variants to register
   * @param typeFactory Calcite type factory
   */
  public FunctionConverter(List<F> functions, RelDataTypeFactory typeFactory) {
    this(functions, Collections.EMPTY_LIST, typeFactory, TypeConverter.DEFAULT);
  }

  /**
   * Creates a converter with functions and additional operator signatures.
   *
   * <p>If there are multiple functions provided with the same name and signature (e.g., from
   * different extension URNs), the last one in the list will be given precedence during Calcite to
   * Substrait conversion.
   *
   * @param functions function variants to register
   * @param additionalSignatures extra Calcite operator signatures to map
   * @param typeFactory Calcite type factory
   * @param typeConverter type converter to Substrait
   */
  public FunctionConverter(
      List<F> functions,
      List<FunctionMappings.Sig> additionalSignatures,
      RelDataTypeFactory typeFactory,
      TypeConverter typeConverter) {
    this.rexBuilder = new RexBuilder(typeFactory);
    this.typeConverter = typeConverter;
    List<FunctionMappings.Sig> signatures =
        new ArrayList<>(getSigs().size() + additionalSignatures.size());
    signatures.addAll(additionalSignatures);
    signatures.addAll(getSigs());
    this.typeFactory = typeFactory;
    // Set-valued: two same-key declarations from different extensions map to the same operator,
    // and a duplicate entry would make the lookup treat one operator as an ambiguity.
    this.substraitFuncKeyToSqlOperatorMap = LinkedHashMultimap.create();

    ArrayListMultimap<String, F> nameToFn = ArrayListMultimap.<String, F>create();
    for (F f : functions) {
      nameToFn.put(f.name().toLowerCase(Locale.ROOT), f);
    }

    Multimap<String, FunctionMappings.Sig> calciteOperators =
        signatures.stream()
            .collect(
                Multimaps.toMultimap(
                    FunctionMappings.Sig::name, Function.identity(), ArrayListMultimap::create));
    Map<SqlOperator, FunctionFinder> matcherMap = new HashMap<>();
    for (String key : nameToFn.keySet()) {
      Collection<Sig> sigs = calciteOperators.get(key);
      if (sigs.isEmpty()) {
        LOGGER.atDebug().log("No binding for function: {}", key);
      }

      for (Sig sig : sigs) {
        List<F> implList = nameToFn.get(key);
        if (!implList.isEmpty()) {
          matcherMap.put(sig.operator(), new FunctionFinder(key, sig.operator(), implList));
        }
      }
    }

    for (Entry<String, F> entry : nameToFn.entries()) {
      String key = entry.getKey();
      F func = entry.getValue();
      for (FunctionMappings.Sig sig : calciteOperators.get(key)) {
        substraitFuncKeyToSqlOperatorMap.put(func.key(), sig.operator());
      }
    }

    this.signatures = matcherMap;
  }

  /**
   * Resolves a Calcite {@link SqlOperator} from a Substrait function key (Substrait → Calcite).
   *
   * <p>Given a Substrait function key (e.g., "concat:str_str") and output type, this method finds
   * the corresponding Calcite {@link SqlOperator}. When multiple operators match, the output type
   * is used to disambiguate.
   *
   * @param key Substrait function key (e.g., {@code concat:str_str})
   * @param outputType expected Substrait output type used for disambiguation
   * @return matching {@link SqlOperator}, or empty if none
   */
  public Optional<SqlOperator> getSqlOperatorFromSubstraitFunc(String key, Type outputType) {
    return getSqlOperatorFromSubstraitFunc(key, outputType, java.util.Collections.emptyList());
  }

  /**
   * Converts a Substrait function to a Calcite {@link SqlOperator} (Substrait → Calcite direction).
   *
   * <p>Given a Substrait function key (e.g., "std_dev:req_fp64"), output type, and function
   * arguments (which may include a {@code distribution} {@link io.substrait.expression.EnumArg}),
   * this method finds the corresponding Calcite {@link SqlOperator}. When multiple operators match,
   * the output type and the {@code distribution} enum argument are used to disambiguate.
   *
   * <p>For example, both STDDEV_POP and STDDEV_SAMP map to "std_dev:req_fp64", but differ in the
   * {@code distribution} enum argument (POPULATION vs SAMPLE).
   *
   * @param key the Substrait function key (function name with type signature)
   * @param outputType the expected output type
   * @param arguments the function arguments (used to read the {@code distribution} enum argument)
   * @return the matching {@link SqlOperator}, or empty if no match found
   */
  public Optional<SqlOperator> getSqlOperatorFromSubstraitFunc(
      String key, Type outputType, List<FunctionArg> arguments) {
    Map<SqlOperator, FunctionMappings.TypeBasedResolver> resolver = getTypeBasedResolver();
    Collection<SqlOperator> operators = substraitFuncKeyToSqlOperatorMap.get(key);
    if (operators.isEmpty()) {
      return Optional.empty();
    }

    // only one SqlOperator is possible
    if (operators.size() == 1) {
      return Optional.of(operators.iterator().next());
    }

    // First, filter by output type to ensure type compatibility
    String outputTypeStr = outputType.accept(ToTypeString.INSTANCE);
    List<SqlOperator> typeFilteredOperators =
        operators.stream()
            .filter(
                operator ->
                    resolver.containsKey(operator)
                        && resolver.get(operator).types().contains(outputTypeStr))
            .collect(Collectors.toList());

    // If type filtering resolved to a single operator, return it
    if (typeFilteredOperators.size() == 1) {
      return Optional.of(typeFilteredOperators.get(0));
    }

    // If still ambiguous and a distribution enum argument is present, disambiguate by it.
    // Both the population and sample operators share one key (e.g. variance:req_fp32), since the
    // SAMPLE/POPULATION value lives in the argument, not the signature.
    Optional<String> distribution = distributionArgument(arguments);
    List<SqlOperator> resolvedOperators = typeFilteredOperators;
    if (distribution.isPresent()) {
      List<SqlOperator> candidates =
          typeFilteredOperators.isEmpty() ? List.copyOf(operators) : typeFilteredOperators;
      resolvedOperators = filterByDistribution(candidates, distribution.get());
    }

    // only one SqlOperator is possible
    if (resolvedOperators.size() == 1) {
      return Optional.of(resolvedOperators.get(0));
    } else if (resolvedOperators.size() > 1) {
      throw new IllegalStateException(
          String.format(
              "Found %d SqlOperators: %s for function %s",
              resolvedOperators.size(), resolvedOperators, key));
    }
    return Optional.empty();
  }

  /**
   * Extracts the value of the {@code distribution} enum argument, if present.
   *
   * <p>This returns the value of the first {@link EnumArg} in the argument list. It assumes the
   * only enum argument that disambiguates between operators sharing a key is the {@code
   * distribution} argument of {@code std_dev}/{@code variance} — the only enum-argument aggregate
   * functions currently mapped. {@link #filterByDistribution} rejects values it does not recognize.
   *
   * @param arguments the Substrait function arguments
   * @return the distribution value (e.g. {@code SAMPLE} / {@code POPULATION}) if an {@link EnumArg}
   *     is present
   */
  private static Optional<String> distributionArgument(List<FunctionArg> arguments) {
    if (arguments == null) {
      return Optional.empty();
    }
    return arguments.stream()
        .filter(arg -> arg instanceof EnumArg)
        .map(arg -> (EnumArg) arg)
        .flatMap(arg -> arg.value().stream())
        .findFirst();
  }

  /**
   * Filters SqlOperators based on the {@code distribution} enum argument.
   *
   * <p>For statistical functions like STDDEV and VAR, the {@code distribution} argument determines
   * whether to use the population or sample variant:
   *
   * <ul>
   *   <li>distribution=POPULATION → STDDEV_POP, VAR_POP
   *   <li>distribution=SAMPLE → STDDEV_SAMP, VAR_SAMP
   * </ul>
   *
   * @param operators the list of candidate SqlOperators
   * @param distributionValue the distribution value from the Substrait enum argument
   * @return filtered list of SqlOperators matching the distribution
   */
  private List<SqlOperator> filterByDistribution(
      List<SqlOperator> operators, String distributionValue) {
    return operators.stream()
        .filter(
            operator -> {
              SqlKind kind = operator.getKind();
              // Match distribution value to SqlKind. Enum option values are matched
              // case-insensitively, per the spec — the exactness of the plan's spelling is a
              // reverse-conversion concern the binding takes care of.
              if (StatisticalDistribution.POPULATION.name().equalsIgnoreCase(distributionValue)) {
                return kind == SqlKind.STDDEV_POP || kind == SqlKind.VAR_POP;
              } else if (StatisticalDistribution.SAMPLE
                  .name()
                  .equalsIgnoreCase(distributionValue)) {
                return kind == SqlKind.STDDEV_SAMP || kind == SqlKind.VAR_SAMP;
              }
              throw new IllegalArgumentException(
                  String.format(
                      "Unknown distribution value '%s' for operator %s", distributionValue, kind));
            })
        .collect(Collectors.toList());
  }

  /**
   * Returns the resolver used to disambiguate Calcite operators by output type.
   *
   * @return map from {@link SqlOperator} to type-based resolver
   */
  private Map<SqlOperator, FunctionMappings.TypeBasedResolver> getTypeBasedResolver() {
    return FunctionMappings.OPERATOR_RESOLVER;
  }

  /**
   * Provides the set of Calcite operator signatures supported by this converter.
   *
   * @return immutable list of supported signatures
   */
  protected abstract ImmutableList<FunctionMappings.Sig> getSigs();

  /**
   * Helper class for locating and matching Calcite {@link org.apache.calcite.sql.SqlOperator}
   * signatures to Substrait functions.
   *
   * <p>Used during expression conversion to determine if a given {@link
   * org.apache.calcite.rex.RexCall} corresponds to a known Substrait function and to validate
   * argument counts.
   */
  protected class FunctionFinder {
    private final String substraitName;
    private final SqlOperator operator;
    private final List<F> functions;
    private final ListMultimap<String, F> directMap;
    private final Optional<SingularArgumentMatcher<F>> singularInputType;
    private final Util.IntRange argRange;

    /**
     * Creates a function finder for a Substrait name/operator over given variants.
     *
     * @param substraitName canonical Substrait function name
     * @param operator Calcite operator being matched
     * @param functions registered function variants for this name
     */
    public FunctionFinder(String substraitName, SqlOperator operator, List<F> functions) {
      this.substraitName = substraitName;
      this.operator = operator;
      this.functions = functions;
      this.argRange =
          Util.IntRange.of(
              functions.stream().mapToInt(t -> t.getRange().getStartInclusive()).min().getAsInt(),
              functions.stream().mapToInt(t -> t.getRange().getEndExclusive()).max().getAsInt());
      this.singularInputType = getSingularInputType(functions);
      ImmutableListMultimap.Builder<String, F> directMap = ImmutableListMultimap.builder();
      for (F func : functions) {
        String key = func.key();
        directMap.put(key, func);
        if (func.requiredArguments().size() != func.args().size()) {
          directMap.put(
              SimpleExtension.constructFunctionSignature(substraitName, func.requiredArguments()),
              func);
        }
      }
      this.directMap = directMap.build();
    }

    /**
     * Returns whether the given argument count is within this operator's allowed range.
     *
     * @param count number of operands
     * @return {@code true} if allowed; otherwise {@code false}
     */
    public boolean allowedArgCount(int count) {
      return argRange.within(count);
    }

    /**
     * Returns whether the reverse (Calcite → Substrait) direction would map a call carrying the
     * given resolved arguments back to exactly the given declaration. Reverse matching first tries
     * a direct signature-key lookup built from the operand types and takes the <em>last</em>
     * variant registered under the key that hits — so a plan invoking {@code count(any)} with an
     * {@code i32} operand reconstructs as {@code count(i32)} whenever that variant exists. Without
     * a direct hit it consults the same matchers the reverse direction runs — {@code
     * signatureMatch} over the argument types and output type, then the singular-wildcard chain
     * over their least restrictive type — and requires the variant they select to be this
     * declaration.
     *
     * <p>The key is built from the plan's arguments rather than from Calcite operands, so it
     * mirrors the reverse direction only for the argument kinds that survive the round trip as an
     * operand in the same position: value arguments, and an enum argument in the leading position
     * the reverse direction prepends it to. A type argument spells itself as its concrete type here
     * but as {@code type} in the declaration key, so it never matches one; an enum argument on an
     * operator that does not encode it has no operand at all, and only the caller knows the
     * operator. Callers must therefore exclude both — as the aggregate caller does before it
     * reaches here. Where the consulted matchers cannot be reproduced faithfully — non-value
     * operands past the direct lookup, an argument count the finder rejects, a matcher failure —
     * this fails towards {@code false}, which costs only a carried binding.
     *
     * @param declaration the declaration a plan invoked
     * @param arguments the invocation's resolved arguments
     * @param outputType the Substrait output type the converted call will carry
     * @return {@code true} if re-matching can only reconstruct that declaration
     */
    public boolean uniquelyProvides(
        SimpleExtension.Function declaration, List<ResolvedArgument> arguments, Type outputType) {
      boolean present = false;
      for (F function : functions) {
        if (function.getAnchor().equals(declaration.getAnchor())) {
          present = true;
          break;
        }
      }
      if (!present) {
        return false;
      }
      // Mirror of attemptMatch's direct lookup: the key is built from the operand type strings, an
      // enum operand spelled "req" — candidateKeys also probes "opt", which no declaration key can
      // contain — and the LAST variant registered under the first key that hits wins.
      Optional<String> directKey =
          candidateKeys(arguments).filter(directMap::containsKey).findFirst();
      if (directKey.isPresent()) {
        List<F> variants = directMap.get(directKey.get());
        return variants.get(variants.size() - 1).getAnchor().equals(declaration.getAnchor());
      }
      // Without a direct hit the reverse direction runs the coerced and singular-wildcard paths;
      // consult the same matchers it uses and require them to select this declaration. A call
      // those matchers cannot be consulted for faithfully — non-value operands, an argument count
      // the finder rejects outright, or a matcher failure — keeps its binding instead.
      if (!allowedArgCount(arguments.size())) {
        return false;
      }
      List<Type> valueTypes = new ArrayList<>();
      for (ResolvedArgument argument : arguments) {
        if (argument.kind() != ResolvedArgument.Kind.VALUE) {
          return false;
        }
        valueTypes.add(argument.type().orElseThrow(IllegalStateException::new));
      }
      try {
        // matchCoerced consults signatureMatch with the operand types as they are; note it checks
        // neither per-variant arity (a shorter declaration matches by repeating its trailing
        // argument) nor anything a wrapper could veto, so the selected variant is authoritative.
        Optional<F> bySignature = signatureMatch(valueTypes, outputType);
        if (bySignature.isPresent()) {
          return bySignature.get().getAnchor().equals(declaration.getAnchor());
        }
        // matchByLeastRestrictive consults the singular-wildcard chain with the operands' least
        // restrictive type; it ignores the output type entirely.
        if (!singularInputType.isPresent()) {
          return false;
        }
        List<RelDataType> calciteTypes = new ArrayList<>();
        for (Type valueType : valueTypes) {
          calciteTypes.add(typeConverter.toCalcite(typeFactory, valueType));
        }
        RelDataType leastRestrictive = typeFactory.leastRestrictive(calciteTypes);
        if (leastRestrictive == null) {
          return false;
        }
        Optional<F> bySingular =
            singularInputType
                .get()
                .tryMatch(typeConverter.toSubstrait(leastRestrictive), outputType);
        return bySingular.isPresent()
            && bySingular.get().getAnchor().equals(declaration.getAnchor());
      } catch (RuntimeException e) {
        // If the selection cannot be reproduced, the reverse direction is not predictable either;
        // carrying the binding sidesteps it entirely.
        return false;
      }
    }

    private Stream<String> candidateKeys(List<ResolvedArgument> arguments) {
      if (arguments.isEmpty()) {
        return Stream.of(substraitName + ":");
      }
      List<List<String>> argTypeLists = new ArrayList<>();
      for (ResolvedArgument argument : arguments) {
        if (argument.kind() == ResolvedArgument.Kind.ENUM) {
          argTypeLists.add(List.of("req", "opt"));
        } else {
          argTypeLists.add(
              List.of(
                  argument
                      .type()
                      .orElseThrow(IllegalStateException::new)
                      .accept(ToTypeString.INSTANCE)));
        }
      }
      return Utils.crossProduct(argTypeLists)
          .map(typeList -> substraitName + ":" + String.join("_", typeList));
    }

    /**
     * Attempts an exact signature match against required arguments and return type.
     *
     * @param inputTypes operand types (Substrait)
     * @param outputType expected output type (Substrait)
     * @return matching function variant if found; otherwise empty
     */
    private Optional<F> signatureMatch(List<Type> inputTypes, Type outputType) {
      for (F function : functions) {
        // Make sure that arguments & return are within bounds and match the types
        TypeExpression funcReturnType = function.returnType();
        boolean returnTypeMatches = isReturnTypeMatch(outputType, funcReturnType);

        List<SimpleExtension.Argument> args = function.requiredArguments();

        if (returnTypeMatches && inputTypesMatchDefinedArguments(inputTypes, args)) {
          return Optional.of(function);
        }
      }

      return Optional.empty();
    }

    private List<F> signatureMatches(List<Type> inputTypes, Type outputType) {
      List<F> matches = new ArrayList<>();
      for (F function : functions) {
        List<SimpleExtension.Argument> args = function.requiredArguments();
        // A variant without arguments takes no operands; signatureMatch never reaches one here
        // because it stops at the first match, and the check below would index it at -1.
        if (args.isEmpty() && !inputTypes.isEmpty()) {
          continue;
        }
        if (isReturnTypeMatch(outputType, function.returnType())
            && inputTypesMatchDefinedArguments(inputTypes, args)) {
          matches.add(function);
        }
      }
      return matches;
    }

    private boolean isReturnTypeMatch(final Type outputType, final TypeExpression funcReturnType) {
      if (funcReturnType instanceof ParameterizedType) {
        return isMatch(outputType, (ParameterizedType) funcReturnType);
      }

      if (funcReturnType instanceof Type) {
        // For non-parameterized return types, check if they match
        Type targetType = (Type) funcReturnType;

        if (outputType instanceof ParameterizedType) {
          // outputType is parameterized but targetType is not - use visitor pattern
          return ((ParameterizedType) outputType)
              .accept(new IgnoreNullableAndParameters(targetType));
        }

        // Both are non-parameterized types - compare them directly
        return outputType.getClass().equals(targetType.getClass());
      }

      return false;
    }

    /**
     * Checks that input types satisfy the function's required arguments.
     *
     * <p>Ensures variadic arguments share a type and matched wildcards (anyN) are consistent.
     *
     * @param inputTypes operand types to verify
     * @param args expected arguments as defined in a {@link SimpleExtension.Function}
     * @return {@code true} if compatible; otherwise {@code false}
     */
    private boolean inputTypesMatchDefinedArguments(
        List<Type> inputTypes, List<SimpleExtension.Argument> args) {

      Map<String, Set<Type>> wildcardToType = new HashMap<>();
      for (int i = 0; i < inputTypes.size(); i++) {
        Type givenType = inputTypes.get(i);
        SimpleExtension.ValueArgument wantType =
            (SimpleExtension.ValueArgument)
                args.get(
                    // Variadic arguments should match the last argument's type
                    Integer.min(i, args.size() - 1));

        if (!isMatch(givenType, wantType.value())) {
          return false;
        }

        // Register the wildcard to type
        if (wantType.value().isWildcard()) {
          wildcardToType
              .computeIfAbsent(
                  wantType.value().accept(ToTypeString.ToTypeLiteralStringLossless.INSTANCE),
                  k -> new HashSet<>())
              .add(givenType);
        }
      }

      // If all the types match, check if the wildcard types are compatible.
      // TODO: Determine if non-enumerated wildcard types (i.e. `any` as opposed to `any1`) need to
      //   have the same type.
      return wildcardToType.values().stream().allMatch(s -> s.size() == 1);
    }

    /**
     * Derives singular-argument matchers for variants whose required arguments share one type.
     *
     * @param functions variants to inspect
     * @return optional matcher chain; empty if none
     */
    private Optional<SingularArgumentMatcher<F>> getSingularInputType(List<F> functions) {
      List<SingularArgumentMatcher<F>> matchers = new ArrayList<>();
      for (F f : functions) {

        ParameterizedType firstType = null;

        // determine if all the required arguments are the of the same type. If so,
        for (Argument a : f.requiredArguments()) {
          if (!(a instanceof SimpleExtension.ValueArgument)) {
            firstType = null;
            break;
          }

          ParameterizedType pt = ((SimpleExtension.ValueArgument) a).value();

          if (firstType == null) {
            firstType = pt;
          } else {
            // TODO: decide if this is too lenient.
            if (!isMatch(firstType, pt)) {
              firstType = null;
              break;
            }
          }
        }

        if (firstType != null) {
          matchers.add(singular(f, firstType));
        }
      }

      switch (matchers.size()) {
        case 0:
          return Optional.empty();
        case 1:
          return Optional.of(matchers.get(0));
        default:
          return Optional.of(chained(matchers));
      }
    }

    /**
     * Creates a matcher for a single repeated parameter type.
     *
     * @param function function variant
     * @param type repeated parameter type
     * @return matcher accepting input/output types
     */
    private SingularArgumentMatcher<F> singular(F function, ParameterizedType type) {
      return (inputType, outputType) -> {
        boolean check = isMatch(inputType, type);
        if (check) {
          return Optional.of(function);
        }
        return Optional.empty();
      };
    }

    /**
     * Chains multiple singular matchers, returning the first successful match.
     *
     * @param matchers matchers to try in order
     * @return composite matcher
     */
    private SingularArgumentMatcher<F> chained(List<SingularArgumentMatcher<F>> matchers) {
      return (inputType, outputType) -> {
        for (SingularArgumentMatcher<F> s : matchers) {
          Optional<F> outcome = s.tryMatch(inputType, outputType);
          if (outcome.isPresent()) {
            return outcome;
          }
        }

        return Optional.empty();
      };
    }

    /*
     * In case of a `RexLiteral` of an Enum value try both `req` and `op` signatures
     * for that argument position.
     */
    /**
     * Produces candidate signature keys considering enum literals as required/optional.
     *
     * @param rexOperands operand RexNodes
     * @param opTypes operand type strings (Substrait)
     * @return stream of candidate key suffixes to test
     * @throws IllegalStateException if the operand and operand type counts differ
     */
    private Stream<String> matchKeys(List<RexNode> rexOperands, List<String> opTypes) {

      if (rexOperands.size() != opTypes.size()) {
        throw new IllegalStateException(
            String.format(
                "Operand count (%d) does not match operand type count (%d)",
                rexOperands.size(), opTypes.size()));
      }

      if (rexOperands.isEmpty()) {
        return Stream.of("");
      } else {
        List<List<String>> argTypeLists =
            Streams.zip(
                    rexOperands.stream(),
                    opTypes.stream(),
                    (rexArg, opType) -> {
                      boolean isOption = false;
                      if (rexArg instanceof RexLiteral) {
                        isOption = ((RexLiteral) rexArg).getValue() instanceof Enum;
                      }
                      return isOption ? List.of("req", "opt") : List.of(opType);
                    })
                .collect(Collectors.toList());

        return Utils.crossProduct(argTypeLists)
            .map(typList -> typList.stream().collect(Collectors.joining("_")));
      }
    }

    /**
     * Converts a Calcite call to a Substrait function invocation (Calcite → Substrait).
     *
     * <p>Tries direct signature match, then coercion, then least-restrictive type resolution.
     *
     * @param call generic call wrapper (operands and type)
     * @param topLevelConverter converter from {@link RexNode} to Substrait {@link Expression}
     * @return matched binding, or empty if none
     */
    public Optional<T> attemptMatch(C call, Function<RexNode, Expression> topLevelConverter) {

      /*
       * Here the RexLiteral with an Enum value is mapped to String Literal.
       * Not enough context here to construct a substrait EnumArg.
       * Once a FunctionVariant is resolved we can map the String Literal
       * to a EnumArg.
       *
       * Note that if there are multiple registered function extensions which can match a particular Call,
       * the last one added to the extension collection will be matched.
       */
      List<RexNode> operandsList = call.getOperands().collect(Collectors.toList());
      List<Expression> operands =
          call.getOperands().map(topLevelConverter).collect(Collectors.toList());
      List<Type> opTypes = operands.stream().map(Expression::getType).collect(Collectors.toList());

      Type outputType = typeConverter.toSubstrait(call.getType());

      // try to do a direct match
      List<String> typeStrings =
          opTypes.stream().map(t -> t.accept(ToTypeString.INSTANCE)).collect(Collectors.toList());
      Stream<String> possibleKeys = matchKeys(operandsList, typeStrings);

      Optional<String> directMatchKey =
          possibleKeys
              .map(argList -> substraitName + ":" + argList)
              .filter(directMap::containsKey)
              .findFirst();

      if (directMatchKey.isPresent()) {
        List<F> variants = directMap.get(directMatchKey.get());
        if (variants.isEmpty()) {

          return Optional.empty();
        }

        F variant = variants.get(variants.size() - 1);
        variant.validateOutputType(operands, outputType);
        List<FunctionArg> funcArgs =
            IntStream.range(0, operandsList.size())
                .mapToObj(
                    i -> {
                      RexNode r = operandsList.get(i);
                      Expression o = operands.get(i);
                      if (EnumConverter.isEnumValue(r)) {
                        return EnumConverter.fromRex(variant, (RexLiteral) r, i).orElse(null);
                      } else {
                        return o;
                      }
                    })
                .collect(Collectors.toList());
        boolean allArgsMapped = funcArgs.stream().filter(Objects::isNull).findFirst().isEmpty();
        if (allArgsMapped) {
          return Optional.of(generateBinding(call, variant, funcArgs, outputType));
        } else {
          return Optional.empty();
        }
      }

      // Try matchCoerced even if singularInputType is empty.
      // This handles functions with mixed argument types like strftime(timestamp, string)
      Optional<T> coerced = matchCoerced(call, outputType, operands);
      if (coerced.isPresent()) {
        return coerced;
      }

      if (singularInputType.isPresent()) {
        return matchByLeastRestrictive(call, outputType, operands);
      }

      return Optional.empty();
    }

    /**
     * Tries matching using Calcite's least-restrictive type for operands.
     *
     * @param call generic call wrapper
     * @param outputType expected output type (Substrait)
     * @param operands converted operand expressions
     * @return binding if a singular-type variant matches; otherwise empty
     */
    private Optional<T> matchByLeastRestrictive(
        C call, Type outputType, List<Expression> operands) {
      RelDataType leastRestrictive =
          typeFactory.leastRestrictive(
              call.getOperands().map(RexNode::getType).collect(Collectors.toList()));
      if (leastRestrictive == null) {
        return Optional.empty();
      }
      Type type = typeConverter.toSubstrait(leastRestrictive);
      Optional<F> out = singularInputType.orElseThrow().tryMatch(type, outputType);

      List<RelDataType> calciteTypes =
          call.getOperands().map(RexNode::getType).collect(Collectors.toList());
      return out.map(
          declaration -> {
            List<Expression> coercedArgs =
                Streams.zip(
                        operands.stream(),
                        calciteTypes.stream(),
                        (operand, calciteType) -> coerceToward(operand, calciteType, type))
                    .collect(Collectors.toList());
            Optional<Type> common = losslessCommonType(operands, calciteTypes, type);
            if (!binds(declaration, coercedArgs, outputType) && common.isPresent()) {
              // A parameter the operands share, like the any1 of gte(any1, any1), only binds once
              // they have one type, so they all take a type that holds each of them exactly.
              List<Expression> exact =
                  operands.stream()
                      .map(operand -> castUnlessEqual(operand, common.get()))
                      .collect(Collectors.toList());
              if (binds(declaration, exact, outputType)) {
                coercedArgs = exact;
              }
            }
            declaration.validateOutputType(coercedArgs, outputType);
            return generateBinding(call, out.get(), coercedArgs, outputType);
          });
    }

    /**
     * Tries matching by coercing each operand to its Substrait type and checking signatures.
     *
     * @param call generic call wrapper
     * @param outputType expected output type (Substrait)
     * @param expressions operand expressions
     * @return binding if a signature match is found; otherwise empty
     */
    private Optional<T> matchCoerced(C call, Type outputType, List<Expression> expressions) {
      // Convert the operands to the proper Substrait type
      List<Type> operandTypes =
          call.getOperands()
              .map(RexNode::getType)
              .map(typeConverter::toSubstrait)
              .collect(Collectors.toList());

      // See if all the input types can be made to match the function
      List<F> candidates = signatureMatches(operandTypes, outputType);
      if (candidates.isEmpty()) {
        return Optional.empty();
      }

      List<Expression> coercedArgs =
          Streams.zip(
                  expressions.stream(), operandTypes.stream(), FunctionConverter::coerceArgument)
              .collect(Collectors.toList());
      // The signature match takes any string for any other, so a candidate may not bind the
      // operands as they are: a char(n) operand of a varchar declaration becomes a varchar(n), and
      // one of a string declaration a string. The first candidate that binds is taken, and the
      // first one as before when none does.
      List<Expression> varchars =
          coercedArgs.stream()
              .map(FunctionConverter::fixedCharAsVarChar)
              .collect(Collectors.toList());
      for (F candidate : candidates) {
        for (List<Expression> arguments :
            List.of(coercedArgs, varchars, asDeclaredStrings(candidate, coercedArgs))) {
          if (binds(candidate, arguments, outputType)) {
            return Optional.of(generateBinding(call, candidate, arguments, outputType));
          }
        }
      }
      return Optional.of(generateBinding(call, candidates.get(0), coercedArgs, outputType));
    }

    /**
     * Returns the canonical Substrait name this finder resolves.
     *
     * @return Substrait function name
     */
    protected String getSubstraitName() {
      return substraitName;
    }

    /**
     * Returns the Calcite operator associated with this finder.
     *
     * @return Calcite operator
     */
    public SqlOperator getOperator() {
      return operator;
    }
  }

  /**
   * Represents a generic function or operator call abstraction used during expression conversion.
   *
   * <p>Provides access to the operands and the resulting Calcite type of the call.
   */
  public interface GenericCall {
    /**
     * Returns the operand stream for this call.
     *
     * @return stream of {@link RexNode} operands
     */
    Stream<RexNode> getOperands();

    /**
     * Returns the Calcite result type of the call.
     *
     * @return {@link RelDataType} for the call
     */
    RelDataType getType();
  }

  /**
   * Returns whether the declaration binds the given arguments: each of its parameters takes one
   * value from the argument types, each argument it declares concretely has exactly that type, and
   * a string result is not shorter than the call's own. concat:vchar declares one operand's length
   * as its result, so {@code CHAR(2) || CHAR(2)} does not bind it: the four characters would come
   * out as a varchar(2).
   */
  private static boolean binds(
      SimpleExtension.Function declaration, List<Expression> arguments, Type outputType) {
    List<Type> types = arguments.stream().map(Expression::getType).collect(Collectors.toList());
    try {
      TypeExpressionEvaluator.checkBindings(declaration.args(), declaration.variadic(), types);
    } catch (UnsupportedOperationException e) {
      return false;
    }
    List<ParameterizedType> declared = declaredArgumentTypes(declaration);
    for (int index = 0; index < types.size() && !declared.isEmpty(); index++) {
      ParameterizedType argument = declared.get(Math.min(index, declared.size() - 1));
      if (argument instanceof Type
          && !((Type) argument).equalsIgnoringNullability(types.get(index))) {
        return false;
      }
    }
    Optional<Integer> callLength = stringLength(outputType);
    if (callLength.isEmpty()) {
      return true;
    }
    try {
      return stringLength(declaration.resolveType(types))
          .map(length -> length >= callLength.get())
          .orElse(true);
    } catch (UnsupportedOperationException e) {
      return true;
    }
  }

  private static List<ParameterizedType> declaredArgumentTypes(
      SimpleExtension.Function declaration) {
    List<ParameterizedType> types = new ArrayList<>();
    for (SimpleExtension.Argument argument : declaration.args()) {
      if (argument instanceof SimpleExtension.ValueArgument) {
        types.add(((SimpleExtension.ValueArgument) argument).value());
      } else if (argument instanceof SimpleExtension.TypeArgument) {
        types.add(((SimpleExtension.TypeArgument) argument).type());
      }
    }
    return types;
  }

  private static Optional<Integer> stringLength(Type type) {
    if (type instanceof Type.VarChar) {
      return Optional.of(((Type.VarChar) type).length());
    }
    if (type instanceof Type.FixedChar) {
      return Optional.of(((Type.FixedChar) type).length());
    }
    return Optional.empty();
  }

  /**
   * Coerces an operand toward the least restrictive type of a call's operands. An integer operand
   * of a decimal call becomes the decimal that holds every value of its type, as Calcite types it
   * for decimal arithmetic, rather than the least restrictive decimal, whose scale it does not
   * have: {@code decimal(7,2) * INTEGER} multiplies by a {@code decimal(10,0)}. The digits are
   * Calcite's, so they follow the type system in use.
   */
  private static Expression coerceToward(Expression operand, RelDataType calciteType, Type target) {
    if (target instanceof Type.Decimal && SqlTypeUtil.isIntType(calciteType)) {
      return ExpressionCreator.cast(
          TypeCreator.of(operand.getType().nullable()).decimal(calciteType.getPrecision(), 0),
          operand,
          Expression.FailureBehavior.THROW_EXCEPTION);
    }
    return coerceArgument(operand, target);
  }

  /**
   * Returns a type every operand converts to without losing a value. Calcite's least restrictive
   * type is that, except for decimals: past precision 38 it gives up scale, so a {@code
   * decimal(38,0)} and a {@code decimal(3,2)} meet at {@code decimal(38,0)} and the second becomes
   * 0. For decimals the type is built from the most integer digits and the largest scale instead,
   * and there is none when that needs more than 38 digits.
   */
  private static Optional<Type> losslessCommonType(
      List<Expression> operands, List<RelDataType> calciteTypes, Type leastRestrictive) {
    if (!(leastRestrictive instanceof Type.Decimal)) {
      return Optional.of(leastRestrictive);
    }
    int integerDigits = 0;
    int scale = 0;
    for (int index = 0; index < operands.size(); index++) {
      Type type = operands.get(index).getType();
      if (type instanceof Type.Decimal) {
        Type.Decimal decimal = (Type.Decimal) type;
        integerDigits = Math.max(integerDigits, decimal.precision() - decimal.scale());
        scale = Math.max(scale, decimal.scale());
      } else if (SqlTypeUtil.isIntType(calciteTypes.get(index))) {
        integerDigits = Math.max(integerDigits, calciteTypes.get(index).getPrecision());
      } else {
        return Optional.empty();
      }
    }
    if (integerDigits + scale > 38) {
      return Optional.empty();
    }
    return Optional.of(
        TypeCreator.of(leastRestrictive.nullable()).decimal(integerDigits + scale, scale));
  }

  private static Expression castUnlessEqual(Expression operand, Type target) {
    Type type = operand.getType();
    if (type.equalsIgnoringNullability(target)) {
      return operand;
    }
    return ExpressionCreator.cast(
        target.withNullable(type.nullable()), operand, Expression.FailureBehavior.THROW_EXCEPTION);
  }

  /**
   * Casts each char or varchar operand to string where the declaration takes a string there, as
   * like:str_str and replace:str_str_str do.
   */
  private static List<Expression> asDeclaredStrings(
      SimpleExtension.Function declaration, List<Expression> operands) {
    List<ParameterizedType> declared = declaredArgumentTypes(declaration);
    List<Expression> arguments = new ArrayList<>(operands.size());
    for (int index = 0; index < operands.size(); index++) {
      Expression operand = operands.get(index);
      Type type = operand.getType();
      ParameterizedType argument =
          declared.isEmpty() ? null : declared.get(Math.min(index, declared.size() - 1));
      if (argument instanceof Type.Str
          && (type instanceof Type.VarChar || type instanceof Type.FixedChar)) {
        arguments.add(
            ExpressionCreator.cast(
                TypeCreator.of(type.nullable()).STRING,
                operand,
                Expression.FailureBehavior.THROW_EXCEPTION));
      } else {
        arguments.add(operand);
      }
    }
    return arguments;
  }

  private static Expression fixedCharAsVarChar(Expression operand) {
    if (!(operand.getType() instanceof Type.FixedChar)) {
      return operand;
    }
    Type.FixedChar fixedChar = (Type.FixedChar) operand.getType();
    return ExpressionCreator.cast(
        TypeCreator.of(fixedChar.nullable()).varChar(fixedChar.length()),
        operand,
        Expression.FailureBehavior.THROW_EXCEPTION);
  }

  /**
   * Coerces a single expression to the target type, if needed.
   *
   * @param argument expression to coerce
   * @param type target Substrait type
   * @return original expression or casted expression
   */
  private static Expression coerceArgument(Expression argument, Type type) {
    if (isMatch(type, argument.getType())) {
      return argument;
    }

    return ExpressionCreator.cast(type, argument, Expression.FailureBehavior.THROW_EXCEPTION);
  }

  /**
   * Creates the Substrait binding for a matched function variant.
   *
   * @param call generic call wrapper (operands and type)
   * @param function matched extension function variant
   * @param arguments converted function arguments
   * @param outputType expected Substrait output type
   * @return binding to return to the caller
   */
  protected abstract T generateBinding(
      C call, F function, List<? extends FunctionArg> arguments, Type outputType);

  /**
   * Matcher for functions whose required arguments share a single repeated type.
   *
   * @param <F> function variant type
   */
  @FunctionalInterface
  private interface SingularArgumentMatcher<F> {
    /**
     * Attempts a match for the provided input/output types.
     *
     * @param type singular input type
     * @param outputType expected output type
     * @return matching function if successful; otherwise empty
     */
    Optional<F> tryMatch(Type type, Type outputType);
  }

  /**
   * Compares parameterized types, allowing wildcards and ignoring nullability/parameters when
   * appropriate.
   *
   * @param actualType actual parameterized type
   * @param targetType target parameterized type
   * @return {@code true} if compatible; otherwise {@code false}
   */
  private static boolean isMatch(ParameterizedType actualType, ParameterizedType targetType) {
    if (targetType.isWildcard()) {
      return true;
    }
    return actualType.accept(new IgnoreNullableAndParameters(targetType));
  }

  /**
   * Identifies functions that are not mapped in the provided Sig list.
   *
   * @param <F> the type of function extending SimpleExtension.Function
   * @param functions the list of function variants to check
   * @param sigs the list of mapped Sig signatures
   * @return a list of functions that are not found in the Sig mappings (case-insensitive name
   *     comparison)
   */
  public static <F extends SimpleExtension.Function> List<F> getUnmappedFunctions(
      List<F> functions, ImmutableList<FunctionMappings.Sig> sigs) {
    Set<String> mappedNames =
        sigs.stream()
            .map(FunctionMappings.Sig::name)
            .map(name -> name.toLowerCase(Locale.ROOT))
            .collect(Collectors.toSet());

    return functions.stream()
        .filter(fn -> !mappedNames.contains(fn.name().toLowerCase(Locale.ROOT)))
        .collect(Collectors.toList());
  }
}
