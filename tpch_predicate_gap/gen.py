"""Generate TPC-H data with DuckDB's tpch extension (dbgen). Usage: gen.py <sf>"""
import sys, duckdb
sf = sys.argv[1]
con = duckdb.connect(f"tpch-sf{sf}.db")
con.execute("INSTALL tpch; LOAD tpch;")
con.execute("SET threads = 1")  # one thread: rows are stored in dbgen order
con.execute(f"CALL dbgen(sf = {sf})")
for (t,) in con.execute("SHOW TABLES").fetchall():
    print(t, con.execute(f"SELECT count(*) FROM {t}").fetchone()[0])
