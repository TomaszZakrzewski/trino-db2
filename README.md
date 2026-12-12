# Trino Db2 connector [![Actions Status](https://github.com/IBM/trino-db2/workflows/Java%20CI/badge.svg)](https://github.com/IBM/trino-db2/actions)

This is a plugin for [Trino](https://trino.io/) that allow you to use IBM Db2 Jdbc Connection

The plugin version matches the Trino version it is built against (currently `484`). Install it only on a Trino server of the same version.

Notice that it requires the connected database to be Db2 10 or Db2 LUW 9.7+ or greater versions to meet the precision need of the timestamp data type.

See [DEVELOPMENT](DEVELOPMENT.md) for information on development process.

**Limitations**

* It supports read/write Timestamp data type up to precision `9` while
higher precision will not be preserved. Db2 `TIMESTAMP(10)`–`TIMESTAMP(12)` columns are read as `timestamp(9)`.
* `CLOB`/`NCLOB` columns are read as `varchar` and `BLOB` columns as `varbinary`. Filters on them are evaluated by Trino, not pushed down to Db2.
* `varchar` columns longer than `db2.varchar-max-length` are created as `CLOB`, and `varbinary` columns as `BLOB(1G)`.
* `XML` columns are not supported.
* `DROP SCHEMA ... CASCADE` is not supported; drop the tables first.
* Renaming a table into a different schema is not supported.

## Connection Configuration

Create new properties file like `<catalog-name>.properties` inside `etc/catalog` dir:

    connector.name=db2
    connection-url=jdbc:db2://ip:port/database
    connection-user=myuser
    connection-password=mypassword

For a connection with SSL, uses following JDBC URL strings as `connection-url`:

    connection-url=jdbc:db2://ip:port/database:sslConnection=true;

**Notices**:
* the trailing semi-colon is required. Or it will throw SQLException `Invalid database URL syntax`.
* You can use `db2.iam-api-key` to specify API Key instead of user/password if IAM authentication is supported.

See the official document of Db2 JDBC details from the article [Connecting programmatically with JDBC](https://www.ibm.com/support/knowledgecenter/en/SS6NHC/com.ibm.swg.im.dashdb.doc/connecting/connect_connecting_jdbc_applications.html).

## Configuration Properties

| Property Name | Description |
|---------------|-------------|
|`db2.varchar-max-length` | max length of VARCHAR type in a CREATE TABLE or ALTER TABLE command. default is `32672`|
|`db2.iam-api-key` | API Key of IBM Cloud IAM. Use this when choosing IAM authentication instead of user/password |

**Notice**: you may need to customize value of `db2.varchar-max-length` to `32592` when using Db2 warehouse.

## Pass-through queries

The `query` table function sends a query to Db2 as written and returns its result as a table:

```sql
SELECT * FROM TABLE(
  db2.system.query(
    query => 'SELECT TABSCHEMA, TABNAME FROM SYSCAT.TABLES FETCH FIRST 10 ROWS ONLY'));
```

## Cube + Trino + Db2 with Docker Compose

[docker-compose.yml](docker-compose.yml) runs [Cube Core](https://cube.dev/) on top of Trino 484 with this connector. Db2 is not part of the stack: it connects to an existing Db2.

1. Copy `.env.example` to `.env` and set the Db2 connection (`DB2_HOST`, `DB2_PORT`, `DB2_DATABASE`, `DB2_USER`, `DB2_PASSWORD`) and `CUBEJS_API_SECRET`. For a Db2 container that publishes port 50000 on the same machine, keep `DB2_HOST=host.docker.internal`.
2. Run `docker compose up -d --build`. The Trino image builds the plugin from source.
3. Open the Cube playground at http://localhost:4000 and the Trino UI at http://localhost:8080.

The Trino catalog is [docker/trino/catalog/db2.properties](docker/trino/catalog/db2.properties) and takes its values from `.env`. Example cubes over the Db2 `SAMPLE` database are in [docker/cube/model/cubes](docker/cube/model/cubes). Cube's SQL API (Postgres protocol) listens on port `15432`, with user `cube` and `CUBEJS_API_SECRET` as the password.

## _Extra credentials_ Support

Since release `324`, it starts to support the idea of _extra credentials_ where it allows trino client user to provide Db2 username and password as extra credentials that are passed directly to the backend Db2 server when running a query.

1. configure this for the Db2 connector catalog properties file:
```
user-credential-name=db2_user
password-credential-name=db2_password
```
2. passing credentials directly to Db2 server:
```
trino --extra-credential db2_user=user1 --extra-credential db2_password=secret
```

See details from [this answer](https://stackoverflow.com/a/58634432/914967).
