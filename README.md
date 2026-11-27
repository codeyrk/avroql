# avroql

Run SQL queries directly on your Avro data files.

`avroql` exposes a directory of Avro (`.avro`) files as tables behind a
MySQL-compatible server, so you can explore and query them with any standard
MySQL client — the `mysql` CLI, a BI tool, or your language's MySQL driver —
without first loading the data into a database.

## How it works

Point `avroql` at a directory. Each `*.avro` file becomes a table named after
the file (e.g. `events.avro` → table `events`). It then starts a MySQL-protocol
server (via [go-mysql-server]) that you connect to and query with ordinary SQL.

## Install

```bash
go install github.com/codeyrk/avroql/cmd/avroql@latest
```

Or build from source:

```bash
git clone https://github.com/codeyrk/avroql
cd avroql
go build ./cmd/avroql
```

## Usage

```bash
# Serve the Avro files in ./data as SQL tables
avroql ./data
# → server started on 0.0.0.0:3306
```

Then connect with any MySQL client and query:

```bash
mysql -h 127.0.0.1 -P 3306 -u root -proot
```

```sql
SHOW TABLES;
SELECT * FROM events LIMIT 10;
```

## Notes

- This is an early, experimental prototype — expect rough edges.
- The server binds `0.0.0.0:3306` with default `root` / `root` credentials for
  local use. Don't expose it on an untrusted network.
- Built on [go-mysql-server] and [goavro].

[go-mysql-server]: https://github.com/src-d/go-mysql-server
[goavro]: https://github.com/linkedin/goavro

## License

MIT — see [LICENSE](LICENSE).
