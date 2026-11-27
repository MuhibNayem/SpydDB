# ODBC Driver (`libspydodbc.so` & BI Tools)

SpydDB includes a native C **ODBC 3 driver** (`clients/odbc`) linking cleanly with **unixODBC** so BI platforms (Excel, Power BI, Tableau, LibreOffice Base), command-line `isql`, and Python `pyodbc` can query SpydDB over standard SQL and PostgreSQL wire / ODBC semantics.

## 1. Building the Shared Library

Install `unixodbc-dev` and build `libspydodbc.so`:

```sh
cd clients/odbc
./build.sh
# Outputs: ../target/odbc/libspydodbc.so
```

## 2. Configure unixODBC (`odbcinst.ini` & `odbc.ini`)

Add the driver entry to `/etc/odbcinst.ini`:

```ini
[SpydDB]
Description = SpydDB Official ODBC Driver
Driver      = /usr/local/lib/libspydodbc.so
```

Define a Data Source Name (DSN) in `~/.odbc.ini`:

```ini
[SpydDBProd]
Driver     = SpydDB
Servername = 127.0.0.1:5432
UID        = admin
PWD        = YOUR_TOKEN
```

Test interactively from the shell with `isql`:

```sh
isql -v SpydDBProd
```

## 3. Using from Python (`pyodbc`)

```python
import os
import pyodbc

conn_str = (
    "DRIVER={SpydDB};"
    "SERVER=127.0.0.1:5432;"
    "UID=admin;"
    f"PWD={os.environ['SPYD_TOKEN']};"
)

with pyodbc.connect(conn_str) as conn:
    cur = conn.cursor()
    cur.execute("SELECT id, label, amount FROM invoices WHERE amount > ? ORDER BY id", (100,))
    for row in cur.fetchall():
        print(row.id, row.label, row.amount)
```

## 4. C / C++ ODBC API Walkthrough (`SQLAllocHandle`, `SQLPrepare`, `SQLBindParameter`)

```c
#include <sql.h>
#include <sqlext.h>
#include <stdio.h>

int main(void) {
    SQLHENV env = SQL_NULL_HENV;
    SQLHDBC dbc = SQL_NULL_HDBC;
    SQLHSTMT stmt = SQL_NULL_HSTMT;

    SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &env);
    SQLSetEnvAttr(env, SQL_ATTR_ODBC_VERSION, (SQLPOINTER)SQL_OV_ODBC3, 0);
    SQLAllocHandle(SQL_HANDLE_DBC, env, &dbc);

    SQLCHAR out_dsn[512];
    SQLSMALLINT out_len = 0;
    SQLDriverConnect(
        dbc, NULL,
        (SQLCHAR *)"DRIVER={SpydDB};SERVER=127.0.0.1:5432;UID=admin;PWD=YOUR_TOKEN",
        SQL_NTS, out_dsn, sizeof(out_dsn), &out_len, SQL_DRIVER_NOPROMPT);

    SQLAllocHandle(SQL_HANDLE_STMT, dbc, &stmt);
    SQLPrepare(stmt, (SQLCHAR *)"SELECT label, amount FROM invoices WHERE id = ?", SQL_NTS);

    long long target_id = 42;
    SQLLEN ind = 0;
    SQLBindParameter(stmt, 1, SQL_PARAM_INPUT, SQL_C_SBIGINT, SQL_BIGINT, 0, 0, &target_id, 0, &ind);
    SQLExecute(stmt);

    char label[64] = {0};
    SQLLEN label_ind = 0;
    double amount = 0;
    SQLLEN amt_ind = 0;
    SQLBindCol(stmt, 1, SQL_C_CHAR, label, sizeof(label), &label_ind);
    SQLBindCol(stmt, 2, SQL_C_DOUBLE, &amount, sizeof(amount), &amt_ind);

    while (SQLFetch(stmt) == SQL_SUCCESS) {
        printf("label=%s amount=%.2f\n", label, amount);
    }

    SQLFreeHandle(SQL_HANDLE_STMT, stmt);
    SQLDisconnect(dbc);
    SQLFreeHandle(SQL_HANDLE_DBC, dbc);
    SQLFreeHandle(SQL_HANDLE_ENV, env);
    return 0;
}
```
