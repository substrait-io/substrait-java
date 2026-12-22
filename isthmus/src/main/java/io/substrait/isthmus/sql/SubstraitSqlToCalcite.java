package io.substrait.isthmus.sql;

import io.substrait.isthmus.ConverterProvider;
import io.substrait.isthmus.SubstraitTypeSystem;
import io.substrait.isthmus.Utils;
import io.substrait.isthmus.calcite.SubstraitConvertletTable;
import io.substrait.isthmus.calcite.rel.DdlSqlToRelConverter;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.prepare.Prepare;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperatorTable;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql2rel.SqlToRelConverter;

/**
 * Substrait flavoured SQL processor provided as a utility for testing and experimentation,
 * utilizing {@link SubstraitSqlStatementParser} and {@link SubstraitSqlValidator}
 */
public class SubstraitSqlToCalcite {

  /**
   * Converts a SQL statement to a Calcite {@link RelRoot}.
   *
   * @param sqlStatement a SQL statement string
   * @param catalogReader the {@link Prepare.CatalogReader} for finding tables/views referenced in
   *     the SQL statement
   * @return a {@link RelRoot} corresponding to the given SQL statement
   * @throws SqlParseException if there is an error while parsing the SQL statement
   */
  public static RelRoot convertQuery(String sqlStatement, Prepare.CatalogReader catalogReader)
      throws SqlParseException {
    SqlValidator validator = new SubstraitSqlValidator(catalogReader);
    return convertQuery(sqlStatement, catalogReader, validator, createDefaultRelOptCluster());
  }

  /**
   * Converts a SQL statement to a Calcite {@link RelRoot}.
   *
   * @param sqlStatement a SQL statement string
   * @param catalogReader the {@link Prepare.CatalogReader} for finding tables/views referenced in
   *     the SQL statement
   * @param operatorTable the {@link SqlOperatorTable} for controlling valid operators
   * @return a {@link RelRoot} corresponding to the given SQL statement
   * @throws SqlParseException if there is an error while parsing the SQL statement
   * @deprecated Prefer {@link #convertQuery(String, Prepare.CatalogReader, ConverterProvider)}: the
   *     operator table now comes from the {@link ConverterProvider}, which also controls the parser
   *     configuration. To use a custom operator table, subclass {@link ConverterProvider} and
   *     override {@link ConverterProvider#getSqlOperatorTable()}.
   */
  @Deprecated
  public static RelRoot convertQuery(
      String sqlStatement, Prepare.CatalogReader catalogReader, SqlOperatorTable operatorTable)
      throws SqlParseException {
    SqlValidator validator = new SubstraitSqlValidator(catalogReader, operatorTable);
    return convertQuery(sqlStatement, catalogReader, validator, createDefaultRelOptCluster());
  }

  /**
   * Converts a SQL statement to a Calcite {@link RelRoot}, using the parser configuration and
   * operator table from the given {@link ConverterProvider}.
   *
   * @param sqlStatement a SQL statement string
   * @param catalogReader the {@link Prepare.CatalogReader} for finding tables/views referenced in
   *     the SQL statement
   * @param converterProvider the converter provider whose parser config controls identifier casing
   *     and other parser settings, and whose {@link ConverterProvider#getSqlOperatorTable()}
   *     controls the valid operators
   * @return a {@link RelRoot} corresponding to the given SQL statement
   * @throws SqlParseException if there is an error while parsing the SQL statement
   */
  public static RelRoot convertQuery(
      String sqlStatement, Prepare.CatalogReader catalogReader, ConverterProvider converterProvider)
      throws SqlParseException {
    SqlValidator validator =
        new SubstraitSqlValidator(catalogReader, converterProvider.getSqlOperatorTable());
    return convertQuery(
        sqlStatement, catalogReader, validator, createDefaultRelOptCluster(), converterProvider);
  }

  /**
   * Converts a SQL statement to a Calcite {@link RelRoot}.
   *
   * @param sqlStatement a SQL statement
   * @param catalogReader the {@link Prepare.CatalogReader} for finding tables/views referenced in
   *     the SQL statement
   * @param validator the {@link SqlValidator} used to validate the SQL statement. Allows for
   *     additional control of SQL functions and operators via {@link
   *     SqlValidator#getOperatorTable()}
   * @param cluster the {@link RelOptCluster} used when creating {@link RelNode}s during statement
   *     processing. Calcite expects that the {@link RelOptCluster} used during statement processing
   *     is the same as that used during query optimization.
   * @return {@link RelRoot} corresponding to the given SQL statement
   * @throws SqlParseException if there is an error while parsing the SQL statement string
   */
  public static RelRoot convertQuery(
      String sqlStatement,
      Prepare.CatalogReader catalogReader,
      SqlValidator validator,
      RelOptCluster cluster)
      throws SqlParseException {
    return convertQuery(sqlStatement, catalogReader, validator, cluster, ConverterProvider.DEFAULT);
  }

  static RelRoot convertQuery(
      String sqlStatement,
      Prepare.CatalogReader catalogReader,
      SqlValidator validator,
      RelOptCluster cluster,
      ConverterProvider converterProvider)
      throws SqlParseException {
    List<SqlNode> sqlNodes =
        SubstraitSqlStatementParser.parseStatements(sqlStatement, converterProvider);
    if (sqlNodes.size() != 1) {
      throw new IllegalArgumentException(
          String.format("Expected one statement, found: %d", sqlNodes.size()));
    }
    List<RelRoot> relRoots = convert(sqlNodes, catalogReader, validator, cluster);
    // as there was only 1 statement, there should only be 1 root
    return relRoots.get(0);
  }

  /**
   * Converts one or more SQL statements to a List of {@link RelRoot}, with one {@link RelRoot} per
   * statement.
   *
   * @param sqlStatements a string containing one or more SQL statements
   * @param catalogReader the {@link Prepare.CatalogReader} for finding tables/views referenced in
   *     the SQL statements
   * @param operatorTable the {@link SqlOperatorTable} for controlling valid operators
   * @return a list of {@link RelRoot}s corresponding to the given SQL statements
   * @throws SqlParseException if there is an error while parsing the SQL statements
   * @deprecated Prefer {@link #convertQueries(String, Prepare.CatalogReader, ConverterProvider)}:
   *     the operator table now comes from the {@link ConverterProvider}, which also controls the
   *     parser configuration. To use a custom operator table, subclass {@link ConverterProvider}
   *     and override {@link ConverterProvider#getSqlOperatorTable()}.
   */
  @Deprecated
  public static List<RelRoot> convertQueries(
      String sqlStatements, Prepare.CatalogReader catalogReader, SqlOperatorTable operatorTable)
      throws SqlParseException {
    SqlValidator validator = new SubstraitSqlValidator(catalogReader, operatorTable);
    return convertQueries(sqlStatements, catalogReader, validator, createDefaultRelOptCluster());
  }

  /**
   * Converts one or more SQL statements to a List of {@link RelRoot}, with one {@link RelRoot} per
   * statement, using the parser configuration and operator table from the given {@link
   * ConverterProvider}.
   *
   * @param sqlStatements a string containing one or more SQL statements
   * @param catalogReader the {@link Prepare.CatalogReader} for finding tables/views referenced in
   *     the SQL statements
   * @param converterProvider the converter provider whose parser config controls identifier casing
   *     and other parser settings, and whose {@link ConverterProvider#getSqlOperatorTable()}
   *     controls the valid operators
   * @return a list of {@link RelRoot}s corresponding to the given SQL statements
   * @throws SqlParseException if there is an error while parsing the SQL statements
   */
  public static List<RelRoot> convertQueries(
      String sqlStatements,
      Prepare.CatalogReader catalogReader,
      ConverterProvider converterProvider)
      throws SqlParseException {
    SqlValidator validator =
        new SubstraitSqlValidator(catalogReader, converterProvider.getSqlOperatorTable());
    return convertQueries(
        sqlStatements, catalogReader, validator, createDefaultRelOptCluster(), converterProvider);
  }

  /**
   * Converts one or more SQL statements to a List of {@link RelRoot}, with one {@link RelRoot} per
   * statement.
   *
   * @param sqlStatements a string containing one or more SQL statements
   * @param catalogReader the {@link Prepare.CatalogReader} for finding tables/views referenced in
   *     the SQL statements
   * @return a list of {@link RelRoot}s corresponding to the given SQL statements
   * @throws SqlParseException if there is an error while parsing the SQL statements
   */
  public static List<RelRoot> convertQueries(
      String sqlStatements, Prepare.CatalogReader catalogReader) throws SqlParseException {
    SqlValidator validator = new SubstraitSqlValidator(catalogReader);
    return convertQueries(sqlStatements, catalogReader, validator, createDefaultRelOptCluster());
  }

  /**
   * Converts one or more SQL statements to a List of {@link RelRoot}, with one {@link RelRoot} per
   * statement.
   *
   * @param sqlStatements a string containing one or more SQL statements
   * @param catalogReader the {@link Prepare.CatalogReader} for finding tables/views referenced in
   *     the SQL statements
   * @param validator the {@link SqlValidator} used to validate SQL statements. Allows for
   *     additional control of SQL functions and operators via {@link
   *     SqlValidator#getOperatorTable()}
   * @param cluster the {@link RelOptCluster} used when creating {@link RelNode}s during statement
   *     processing. Calcite expects that the {@link RelOptCluster} used during statement processing
   *     is the same as that used during query optimization.
   * @return a list of {@link RelRoot}s corresponding to the given SQL statements
   * @throws SqlParseException if there is an error while parsing the SQL statements
   */
  public static List<RelRoot> convertQueries(
      String sqlStatements,
      Prepare.CatalogReader catalogReader,
      SqlValidator validator,
      RelOptCluster cluster)
      throws SqlParseException {
    return convertQueries(
        sqlStatements, catalogReader, validator, cluster, ConverterProvider.DEFAULT);
  }

  static List<RelRoot> convertQueries(
      String sqlStatements,
      Prepare.CatalogReader catalogReader,
      SqlValidator validator,
      RelOptCluster cluster,
      ConverterProvider converterProvider)
      throws SqlParseException {
    List<SqlNode> sqlNodes =
        SubstraitSqlStatementParser.parseStatements(sqlStatements, converterProvider);
    return convert(sqlNodes, catalogReader, validator, cluster);
  }

  static List<RelRoot> convert(
      List<SqlNode> sqlNodes,
      Prepare.CatalogReader catalogReader,
      SqlValidator validator,
      RelOptCluster cluster) {
    RelOptTable.ViewExpander viewExpander = null;
    SqlToRelConverter converter =
        new SqlToRelConverter(
            viewExpander,
            validator,
            catalogReader,
            cluster,
            SubstraitConvertletTable.INSTANCE,
            SqlToRelConverter.CONFIG);
    DdlSqlToRelConverter ddlSqlToRelConverter = new DdlSqlToRelConverter(converter);
    return sqlNodes.stream()
        .map(sqlNode -> sqlNode.accept(ddlSqlToRelConverter))
        .collect(Collectors.toList());
  }

  static RelOptCluster createDefaultRelOptCluster() {
    RexBuilder rexBuilder =
        new RexBuilder(new JavaTypeFactoryImpl(SubstraitTypeSystem.TYPE_SYSTEM));
    HepProgram program = HepProgram.builder().build();
    RelOptPlanner emptyPlanner = new HepPlanner(program);
    RelOptCluster cluster = RelOptCluster.create(emptyPlanner, rexBuilder);
    Utils.useReflectiveMetadataProvider(cluster);
    return cluster;
  }
}
