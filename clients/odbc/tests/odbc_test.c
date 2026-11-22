/*
 * The ODBC driver, against a real server.
 *
 * This links the driver's shared object directly and calls the ODBC entry
 * points the way a driver manager does, so the test exercises the code a BI
 * tool would: connect with a connection string, prepare, bind a parameter,
 * execute, describe the result, fetch it, and read the diagnosis of a failure.
 *
 * The server must be listening; the address comes from SONICDB_ODBC.
 */
#include <sql.h>
#include <sqlext.h>
#include <sqltypes.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;
static int checks = 0;

static void check(int condition, const char *what) {
    checks++;
    if (!condition) {
        failures++;
        printf("FAIL %s\n", what);
    }
}

static void check_text(const char *actual, const char *expected, const char *what) {
    checks++;
    if (actual == NULL || strcmp(actual, expected) != 0) {
        failures++;
        printf("FAIL %s: expected `%s`, got `%s`\n", what, expected,
               actual == NULL ? "(null)" : actual);
    }
}

/* The connection string the environment names. */
static const char *connection_string(void) {
    const char *value = getenv("SONICDB_ODBC");
    return value != NULL ? value : "SERVER=127.0.0.1:55433;UID=bench;PWD=odbc-token";
}

int main(void) {
    SQLHENV environment = SQL_NULL_HENV;
    SQLHDBC connection = SQL_NULL_HDBC;
    SQLHSTMT statement = SQL_NULL_HSTMT;

    check(SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &environment) == SQL_SUCCESS,
          "an environment is allocated");
    check(SQLSetEnvAttr(environment, SQL_ATTR_ODBC_VERSION, (SQLPOINTER)SQL_OV_ODBC3, 0) ==
              SQL_SUCCESS,
          "the ODBC version is set");
    check(SQLAllocHandle(SQL_HANDLE_DBC, environment, &connection) == SQL_SUCCESS,
          "a connection is allocated");

    SQLCHAR made[512];
    SQLSMALLINT made_length = 0;
    if (SQLDriverConnect(connection, NULL, (SQLCHAR *)connection_string(), SQL_NTS, made,
                         sizeof(made), &made_length, SQL_DRIVER_NOPROMPT) != SQL_SUCCESS) {
        SQLCHAR state[6] = {0};
        SQLCHAR message[512] = {0};
        SQLINTEGER native = 0;
        SQLSMALLINT length = 0;
        SQLGetDiagRec(SQL_HANDLE_DBC, connection, 1, state, &native, message, sizeof(message),
                      &length);
        printf("FAIL connect: %s %s\n", state, message);
        return 1;
    }
    check(1, "a connection string connects");

    /* The product a BI tool shows in its data source list. */
    SQLCHAR product[128] = {0};
    SQLSMALLINT product_length = 0;
    check(SQLGetInfo(connection, SQL_DBMS_NAME, product, sizeof(product), &product_length) ==
              SQL_SUCCESS,
          "the product name is read");
    check_text((const char *)product, "SonicDB", "the product name is SonicDB");

    check(SQLAllocHandle(SQL_HANDLE_STMT, connection, &statement) == SQL_SUCCESS,
          "a statement is allocated");

    /* A collection to read, created by the test so it does not depend on state. */
    check(SQLExecDirect(statement, (SQLCHAR *)"DROP TABLE IF EXISTS odbc_probe", SQL_NTS) ==
              SQL_SUCCESS,
          "a table is dropped if it exists");
    check(SQLExecDirect(statement,
                        (SQLCHAR *)"CREATE TABLE odbc_probe (id BIGINT PRIMARY KEY, label TEXT, "
                                   "amount BIGINT, ratio DOUBLE PRECISION, active BOOLEAN)",
                        SQL_NTS) == SQL_SUCCESS,
          "a table is created");
    check(SQLExecDirect(statement,
                        (SQLCHAR *)"INSERT INTO odbc_probe (id, label, amount, ratio, active) "
                                   "VALUES (1, 'one', 10, 1.5, true), "
                                   "(2, 'two', 20, 2.5, false)",
                        SQL_NTS) == SQL_SUCCESS,
          "two rows are inserted");

    /* A query, described the way a tool describes it before fetching. */
    check(SQLExecDirect(statement,
                        (SQLCHAR *)"SELECT id, label, amount, ratio, active FROM odbc_probe "
                                   "ORDER BY id",
                        SQL_NTS) == SQL_SUCCESS,
          "a query runs");
    SQLSMALLINT columns = 0;
    check(SQLNumResultCols(statement, &columns) == SQL_SUCCESS && columns == 5,
          "the result has five columns");

    SQLCHAR name[128] = {0};
    SQLSMALLINT name_length = 0;
    SQLSMALLINT data_type = 0;
    SQLULEN size = 0;
    SQLSMALLINT digits = 0;
    SQLSMALLINT nullable = 0;
    check(SQLDescribeCol(statement, 1, name, sizeof(name), &name_length, &data_type, &size,
                         &digits, &nullable) == SQL_SUCCESS,
          "a column is described");
    check_text((const char *)name, "id", "the first column is id");
    check(data_type == SQL_BIGINT || data_type == SQL_INTEGER, "id is an integer type");
    check(SQLDescribeCol(statement, 2, name, sizeof(name), &name_length, &data_type, &size,
                         &digits, &nullable) == SQL_SUCCESS,
          "the second column is described");
    check_text((const char *)name, "label", "the second column is label");
    check(data_type == SQL_VARCHAR, "label is a character type");

    /* Bind and fetch: what a tool actually does. */
    long long id = 0;
    SQLLEN id_indicator = 0;
    char label[64] = {0};
    SQLLEN label_indicator = 0;
    double ratio = 0;
    SQLLEN ratio_indicator = 0;
    unsigned char active = 0;
    SQLLEN active_indicator = 0;
    check(SQLBindCol(statement, 1, SQL_C_SBIGINT, &id, sizeof(id), &id_indicator) == SQL_SUCCESS,
          "id is bound");
    check(SQLBindCol(statement, 2, SQL_C_CHAR, label, sizeof(label), &label_indicator) ==
              SQL_SUCCESS,
          "label is bound");
    check(SQLBindCol(statement, 4, SQL_C_DOUBLE, &ratio, sizeof(ratio), &ratio_indicator) ==
              SQL_SUCCESS,
          "ratio is bound");
    check(SQLBindCol(statement, 5, SQL_C_BIT, &active, 1, &active_indicator) == SQL_SUCCESS,
          "active is bound");

    check(SQLFetch(statement) == SQL_SUCCESS, "the first row is fetched");
    check(id == 1, "the first id is 1");
    check_text(label, "one", "the first label is one");
    check(ratio > 1.49 && ratio < 1.51, "the first ratio is 1.5");
    check(active == 1, "the first active is true");

    check(SQLFetch(statement) == SQL_SUCCESS, "the second row is fetched");
    check(id == 2, "the second id is 2");
    check_text(label, "two", "the second label is two");
    check(active == 0, "the second active is false");
    check(SQLFetch(statement) == SQL_NO_DATA, "there is no third row");

    SQLLEN affected = 0;
    check(SQLRowCount(statement, &affected) == SQL_SUCCESS, "the row count is read");
    check(affected == 2, "the result has two rows");

    /* A prepared statement with a bound parameter, which is what an ORM does. */
    check(SQLFreeStmt(statement, SQL_CLOSE) == SQL_SUCCESS, "the cursor is closed");
    check(SQLPrepare(statement,
                     (SQLCHAR *)"SELECT label FROM odbc_probe WHERE id = ?", SQL_NTS) ==
              SQL_SUCCESS,
          "a statement is prepared with a placeholder");
    SQLSMALLINT parameters = 0;
    check(SQLNumParams(statement, &parameters) == SQL_SUCCESS && parameters == 1,
          "the placeholder is one parameter");
    long long bound_id = 2;
    SQLLEN bound_indicator = 0;
    check(SQLBindParameter(statement, 1, SQL_PARAM_INPUT, SQL_C_SBIGINT, SQL_BIGINT, 0, 0,
                           &bound_id, 0, &bound_indicator) == SQL_SUCCESS,
          "the parameter is bound");
    check(SQLExecute(statement) == SQL_SUCCESS, "the prepared statement runs");
    char bound_label[64] = {0};
    SQLLEN bound_label_indicator = 0;
    check(SQLBindCol(statement, 1, SQL_C_CHAR, bound_label, sizeof(bound_label),
                     &bound_label_indicator) == SQL_SUCCESS,
          "the prepared result is bound");
    check(SQLFetch(statement) == SQL_SUCCESS, "the prepared result has a row");
    check_text(bound_label, "two", "the bound parameter selected row two");
    check(SQLFetch(statement) == SQL_NO_DATA, "the bound parameter selected one row");

    /* A failure reports its diagnosis rather than an empty answer. */
    check(SQLFreeStmt(statement, SQL_CLOSE) == SQL_SUCCESS, "the cursor is closed again");
    check(SQLExecDirect(statement, (SQLCHAR *)"SELECT absent FROM odbc_probe", SQL_NTS) ==
              SQL_ERROR,
          "a missing column is an error");
    SQLCHAR state[6] = {0};
    SQLCHAR message[512] = {0};
    SQLINTEGER native = 0;
    SQLSMALLINT length = 0;
    check(SQLGetDiagRec(SQL_HANDLE_STMT, statement, 1, state, &native, message, sizeof(message),
                        &length) == SQL_SUCCESS,
          "the error has a diagnosis");
    check(state[0] != 0, "the diagnosis has a SQLSTATE");
    check(strlen((const char *)message) > 0, "the diagnosis has a message");
    printf("     missing column reports %s: %s\n", state, message);

    /* The catalog a tool browses. */
    check(SQLTables(statement, NULL, 0, NULL, 0, (SQLCHAR *)"odbc_probe", SQL_NTS, NULL, 0) ==
              SQL_SUCCESS,
          "the tables are listed");
    char table_name[128] = {0};
    SQLLEN table_indicator = 0;
    check(SQLBindCol(statement, 3, SQL_C_CHAR, table_name, sizeof(table_name),
                     &table_indicator) == SQL_SUCCESS,
          "the table name is bound");
    check(SQLFetch(statement) == SQL_SUCCESS, "the table list has a row");
    check_text(table_name, "odbc_probe", "the table list names it");

    /* The type list, which is what a BI tool builds its type mapping from.
     * A stub that answered one fabricated row would make every tool map every
     * column to the same type. */
    check(SQLFreeStmt(statement, SQL_CLOSE) == SQL_SUCCESS, "the cursor is closed");
    check(SQLGetTypeInfo(statement, SQL_ALL_TYPES) == SQL_SUCCESS, "the type list is read");
    SQLSMALLINT type_columns = 0;
    check(SQLNumResultCols(statement, &type_columns) == SQL_SUCCESS && type_columns == 19,
          "the type list has the ODBC columns");
    char type_name[64] = {0};
    SQLLEN type_indicator = 0;
    long type_code = 0;
    SQLLEN code_indicator = 0;
    check(SQLBindCol(statement, 1, SQL_C_CHAR, type_name, sizeof(type_name), &type_indicator) ==
              SQL_SUCCESS,
          "the type name is bound");
    check(SQLBindCol(statement, 2, SQL_C_SLONG, &type_code, sizeof(type_code), &code_indicator) ==
              SQL_SUCCESS,
          "the type code is bound");
    int listed = 0;
    int saw_bigint = 0;
    int saw_varchar = 0;
    int saw_timestamp = 0;
    while (SQLFetch(statement) == SQL_SUCCESS) {
        listed++;
        if (strcmp(type_name, "bigint") == 0) {
            saw_bigint = type_code == SQL_BIGINT;
        }
        if (strcmp(type_name, "text") == 0) {
            saw_varchar = type_code == SQL_VARCHAR;
        }
        if (strcmp(type_name, "timestamp") == 0) {
            saw_timestamp = type_code == SQL_TYPE_TIMESTAMP;
        }
    }
    check(listed > 5, "the type list names more than five types");
    check(saw_bigint, "bigint is a SQL_BIGINT");
    check(saw_varchar, "text is a SQL_VARCHAR");
    check(saw_timestamp, "timestamp is a SQL_TYPE_TIMESTAMP");

    /* One type, asked for by name: the same call filters. */
    check(SQLFreeStmt(statement, SQL_CLOSE) == SQL_SUCCESS, "the type cursor is closed");
    check(SQLGetTypeInfo(statement, SQL_INTEGER) == SQL_SUCCESS, "one type is asked for");
    int only_integer = 1;
    while (SQLFetch(statement) == SQL_SUCCESS) {
        only_integer &= type_code == SQL_INTEGER;
    }
    check(only_integer, "asking for one type answers only that type");

    check(SQLFreeStmt(statement, SQL_CLOSE) == SQL_SUCCESS, "the catalog cursor is closed");
    check(SQLColumns(statement, NULL, 0, NULL, 0, (SQLCHAR *)"odbc_probe", SQL_NTS, NULL, 0) ==
              SQL_SUCCESS,
          "the columns are listed");
    /* Every column of the table, which is five: id, label, amount, ratio and
     * active. A leftover table under the same name from an earlier run is
     * dropped at the top, so the filter names one table. */
    int column_rows = 0;
    char column_name[128] = {0};
    SQLLEN column_indicator = 0;
    check(SQLBindCol(statement, 4, SQL_C_CHAR, column_name, sizeof(column_name),
                     &column_indicator) == SQL_SUCCESS,
          "the column name is bound");
    while (SQLFetch(statement) == SQL_SUCCESS) {
        if (strcmp(column_name, "id") == 0 || strcmp(column_name, "label") == 0 ||
            strcmp(column_name, "amount") == 0 || strcmp(column_name, "ratio") == 0 ||
            strcmp(column_name, "active") == 0) {
            column_rows++;
        }
    }
    check(column_rows == 5, "the column list names all five columns");

    check(SQLDisconnect(connection) == SQL_SUCCESS, "the connection disconnects");
    check(SQLFreeHandle(SQL_HANDLE_STMT, statement) == SQL_SUCCESS, "the statement is freed");
    check(SQLFreeHandle(SQL_HANDLE_DBC, connection) == SQL_SUCCESS, "the connection is freed");
    check(SQLFreeHandle(SQL_HANDLE_ENV, environment) == SQL_SUCCESS, "the environment is freed");

    printf("%d checks, %d failed\n", checks, failures);
    return failures == 0 ? 0 : 1;
}
