"""Per-query lineage specs for the TPC-H predicate-gap experiment.

For every TPC-H query, SPEC[n] has:
  inst: {alias: (table, local predicate)}  one entry per relation instance (a table occurrence in the query)
  l3:   list of SQL blocks. Each block returns rowids, one column per instance alias.
        Level L3 = full semi-join reduction (see README.md for the exact rules).
  l4:   same shape, level L4 = the minimum (lineage of the answer). None means "same as l3".
`ans` is a temp table holding the query's answer.
Constants are copied from DuckDB's tpch extension query text.
"""

PRE22 = "substring(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17')"

J2 = """part p, supplier s, partsupp ps, nation n, region r
 WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND p_size = 15 AND p_type LIKE '%BRASS'
 AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE'"""
SUB2 = """partsupp ps2, supplier s2, nation n2, region r2
 WHERE s2.s_suppkey = ps2.ps_suppkey AND s2.s_nationkey = n2.n_nationkey
 AND n2.n_regionkey = r2.r_regionkey AND r2.r_name = 'EUROPE'"""
J3 = """customer c, orders o, lineitem l
 WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey
 AND o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15'"""
J10 = """customer c, orders o, lineitem l, nation n
 WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate >= DATE '1993-10-01'
 AND o_orderdate < DATE '1994-01-01' AND l_returnflag = 'R' AND c_nationkey = n_nationkey"""
D15 = "l_shipdate >= DATE '1996-01-01' AND l_shipdate < DATE '1996-04-01'"
PP16 = """partsupp ps, part p
 WHERE p_partkey = ps_partkey AND p_brand <> 'Brand#45' AND p_type NOT LIKE 'MEDIUM POLISHED%'
 AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)"""
C16 = "s_comment LIKE '%Customer%Complaints%'"
P17 = "p_brand = 'Brand#23' AND p_container = 'MED BOX'"
A17 = "l_quantity < (SELECT 0.2 * avg(l_quantity) FROM lineitem WHERE l_partkey = p_partkey)"
J20 = """supplier s, nation n, partsupp ps, part p
 WHERE s_suppkey = ps_suppkey AND ps_partkey = p_partkey AND p_name LIKE 'forest%'
 AND s_nationkey = n_nationkey AND n_name = 'CANADA'"""
D20 = "l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'"
A20 = f"""ps_availqty > (SELECT 0.5 * sum(l_quantity) FROM lineitem
 WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey AND {D20})"""
CAND21 = """supplier s, lineitem l1, orders o, nation n, lineitem l2
 WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey AND o_orderstatus = 'F'
 AND l1.l_receiptdate > l1.l_commitdate AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA'
 AND l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey"""
ANTI21 = """NOT EXISTS (SELECT * FROM lineitem x WHERE x.l_orderkey = l1.l_orderkey
 AND x.l_suppkey <> l1.l_suppkey AND x.l_receiptdate > x.l_commitdate)"""
L3J21 = "l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate"
AVG22 = f"c_acctbal > (SELECT avg(c_acctbal) FROM customer WHERE c_acctbal > 0.00 AND {PRE22})"
Q19PRED = """(p_partkey = l_partkey AND p_brand = 'Brand#12' AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
  AND l_quantity >= 1 AND l_quantity <= 1 + 10 AND p_size BETWEEN 1 AND 5
  AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON')
 OR (p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
  AND l_quantity >= 10 AND l_quantity <= 10 + 10 AND p_size BETWEEN 1 AND 10
  AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON')
 OR (p_partkey = l_partkey AND p_brand = 'Brand#34' AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
  AND l_quantity >= 20 AND l_quantity <= 20 + 10 AND p_size BETWEEN 1 AND 15
  AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON')"""

SPEC = {}

SPEC[1] = dict(
    inst={"l": ("lineitem", "l_shipdate <= DATE '1998-09-02'")},
    l3=["SELECT l.rowid AS l FROM lineitem l WHERE l_shipdate <= DATE '1998-09-02'"],
    l4=None)

SPEC[2] = dict(
    inst={"p": ("part", "p_size = 15 AND p_type LIKE '%BRASS'"), "s": ("supplier", "TRUE"),
          "ps": ("partsupp", "TRUE"), "n": ("nation", "TRUE"), "r": ("region", "r_name = 'EUROPE'"),
          "ps2": ("partsupp", "TRUE"), "s2": ("supplier", "TRUE"), "n2": ("nation", "TRUE"),
          "r2": ("region", "r_name = 'EUROPE'")},
    l3=[f"SELECT p.rowid AS p, s.rowid AS s, ps.rowid AS ps, n.rowid AS n, r.rowid AS r FROM {J2}",
        f"""SELECT ps2.rowid AS ps2, s2.rowid AS s2, n2.rowid AS n2, r2.rowid AS r2 FROM {SUB2}
            AND ps2.ps_partkey IN (SELECT p_partkey FROM {J2})"""],
    l4=[f"""SELECT p.rowid AS p, s.rowid AS s, ps.rowid AS ps, n.rowid AS n, r.rowid AS r FROM {J2}
            AND (p_partkey, s_name) IN (SELECT p_partkey, s_name FROM ans)""",
        # MIN keeps only the rows that attain the minimum, for the parts in the answer
        f"""SELECT ps2.rowid AS ps2, s2.rowid AS s2, n2.rowid AS n2, r2.rowid AS r2 FROM {SUB2}
            AND (ps2.ps_partkey, ps2.ps_supplycost) IN (
                SELECT ps_partkey, ps_supplycost FROM {J2}
                AND (p_partkey, s_name) IN (SELECT p_partkey, s_name FROM ans))"""])

SPEC[3] = dict(
    inst={"c": ("customer", "c_mktsegment = 'BUILDING'"), "o": ("orders", "o_orderdate < DATE '1995-03-15'"),
          "l": ("lineitem", "l_shipdate > DATE '1995-03-15'")},
    l3=[f"SELECT c.rowid AS c, o.rowid AS o, l.rowid AS l FROM {J3}"],
    l4=[f"SELECT c.rowid AS c, o.rowid AS o, l.rowid AS l FROM {J3} AND l_orderkey IN (SELECT l_orderkey FROM ans)"])

SPEC[4] = dict(
    inst={"o": ("orders", "o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01'"),
          "l": ("lineitem", "l_commitdate < l_receiptdate")},
    l3=["""SELECT o.rowid AS o, l.rowid AS l FROM orders o, lineitem l
           WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01'
           AND l_orderkey = o_orderkey AND l_commitdate < l_receiptdate"""],
    l4=None)

SPEC[5] = dict(
    inst={"c": ("customer", "TRUE"),
          "o": ("orders", "o_orderdate >= DATE '1994-01-01' AND o_orderdate < DATE '1995-01-01'"),
          "l": ("lineitem", "TRUE"), "s": ("supplier", "TRUE"), "n": ("nation", "TRUE"),
          "r": ("region", "r_name = 'ASIA'")},
    l3=["""SELECT c.rowid AS c, o.rowid AS o, l.rowid AS l, s.rowid AS s, n.rowid AS n, r.rowid AS r
           FROM customer c, orders o, lineitem l, supplier s, nation n, region r
           WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = s_suppkey
           AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
           AND r_name = 'ASIA' AND o_orderdate >= DATE '1994-01-01' AND o_orderdate < DATE '1995-01-01'"""],
    l4=None)

P6 = """l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
 AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"""
SPEC[6] = dict(
    inst={"l": ("lineitem", P6)},
    l3=[f"SELECT l.rowid AS l FROM lineitem l WHERE {P6}"],
    l4=None)

SPEC[7] = dict(
    inst={"s": ("supplier", "TRUE"),
          "l": ("lineitem", "l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'"),
          "o": ("orders", "TRUE"), "c": ("customer", "TRUE"),
          "n1": ("nation", "n_name IN ('FRANCE', 'GERMANY')"), "n2": ("nation", "n_name IN ('FRANCE', 'GERMANY')")},
    l3=["""SELECT s.rowid AS s, l.rowid AS l, o.rowid AS o, c.rowid AS c, n1.rowid AS n1, n2.rowid AS n2
           FROM supplier s, lineitem l, orders o, customer c, nation n1, nation n2
           WHERE s_suppkey = l_suppkey AND o_orderkey = l_orderkey AND c_custkey = o_custkey
           AND s_nationkey = n1.n_nationkey AND c_nationkey = n2.n_nationkey
           AND ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY') OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE'))
           AND l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'"""],
    l4=None)

SPEC[8] = dict(
    inst={"p": ("part", "p_type = 'ECONOMY ANODIZED STEEL'"), "s": ("supplier", "TRUE"), "l": ("lineitem", "TRUE"),
          "o": ("orders", "o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'"),
          "c": ("customer", "TRUE"), "n1": ("nation", "TRUE"), "n2": ("nation", "TRUE"),
          "r": ("region", "r_name = 'AMERICA'")},
    l3=["""SELECT p.rowid AS p, s.rowid AS s, l.rowid AS l, o.rowid AS o, c.rowid AS c,
                  n1.rowid AS n1, n2.rowid AS n2, r.rowid AS r
           FROM part p, supplier s, lineitem l, orders o, customer c, nation n1, nation n2, region r
           WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey AND l_orderkey = o_orderkey
           AND o_custkey = c_custkey AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey
           AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey
           AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
           AND p_type = 'ECONOMY ANODIZED STEEL'"""],
    l4=None)

SPEC[9] = dict(
    inst={"p": ("part", "p_name LIKE '%green%'"), "s": ("supplier", "TRUE"), "l": ("lineitem", "TRUE"),
          "ps": ("partsupp", "TRUE"), "o": ("orders", "TRUE"), "n": ("nation", "TRUE")},
    l3=["""SELECT p.rowid AS p, s.rowid AS s, l.rowid AS l, ps.rowid AS ps, o.rowid AS o, n.rowid AS n
           FROM part p, supplier s, lineitem l, partsupp ps, orders o, nation n
           WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey
           AND p_partkey = l_partkey AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey
           AND p_name LIKE '%green%'"""],
    l4=None)

SPEC[10] = dict(
    inst={"c": ("customer", "TRUE"),
          "o": ("orders", "o_orderdate >= DATE '1993-10-01' AND o_orderdate < DATE '1994-01-01'"),
          "l": ("lineitem", "l_returnflag = 'R'"), "n": ("nation", "TRUE")},
    l3=[f"SELECT c.rowid AS c, o.rowid AS o, l.rowid AS l, n.rowid AS n FROM {J10}"],
    l4=[f"""SELECT c.rowid AS c, o.rowid AS o, l.rowid AS l, n.rowid AS n FROM {J10}
            AND c_custkey IN (SELECT c_custkey FROM ans)"""])


def j11(sfx):
    return f"""partsupp ps{sfx}, supplier s{sfx}, nation n{sfx}
 WHERE ps{sfx}.ps_suppkey = s{sfx}.s_suppkey AND s{sfx}.s_nationkey = n{sfx}.n_nationkey
 AND n{sfx}.n_name = 'GERMANY'"""


SPEC[11] = dict(
    inst={"ps": ("partsupp", "TRUE"), "s": ("supplier", "TRUE"), "n": ("nation", "n_name = 'GERMANY'"),
          "ps2": ("partsupp", "TRUE"), "s2": ("supplier", "TRUE"), "n2": ("nation", "n_name = 'GERMANY'")},
    l3=[f"SELECT ps.rowid AS ps, s.rowid AS s, n.rowid AS n FROM {j11('')}",
        f"SELECT ps2.rowid AS ps2, s2.rowid AS s2, n2.rowid AS n2 FROM {j11('2')}"],
    l4=[f"""SELECT ps.rowid AS ps, s.rowid AS s, n.rowid AS n FROM {j11('')}
            AND ps.ps_partkey IN (SELECT ps_partkey FROM ans)""",
        # the scalar SUM in HAVING depends on all of its input
        f"SELECT ps2.rowid AS ps2, s2.rowid AS s2, n2.rowid AS n2 FROM {j11('2')}"])

P12 = """l_shipmode IN ('MAIL', 'SHIP') AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate
 AND l_receiptdate >= DATE '1994-01-01' AND l_receiptdate < DATE '1995-01-01'"""
SPEC[12] = dict(
    inst={"o": ("orders", "TRUE"), "l": ("lineitem", P12)},
    l3=[f"SELECT o.rowid AS o, l.rowid AS l FROM orders o, lineitem l WHERE o_orderkey = l_orderkey AND {P12}"],
    l4=None)

SPEC[13] = dict(
    inst={"c": ("customer", "TRUE"), "o": ("orders", "o_comment NOT LIKE '%special%requests%'")},
    l3=["""SELECT c.rowid AS c, o.rowid AS o FROM customer c LEFT OUTER JOIN orders o
           ON c_custkey = o_custkey AND o_comment NOT LIKE '%special%requests%'"""],
    l4=None)

P14 = "l_shipdate >= DATE '1995-09-01' AND l_shipdate < DATE '1995-10-01'"
SPEC[14] = dict(
    inst={"l": ("lineitem", P14), "p": ("part", "TRUE")},
    l3=[f"SELECT l.rowid AS l, p.rowid AS p FROM lineitem l, part p WHERE l_partkey = p_partkey AND {P14}"],
    l4=None)

SPEC[15] = dict(
    inst={"s": ("supplier", "TRUE"), "l": ("lineitem", D15), "l2": ("lineitem", D15)},
    l3=[f"SELECT s.rowid AS s, l.rowid AS l FROM supplier s, lineitem l WHERE s_suppkey = l_suppkey AND {D15}",
        f"SELECT l2.rowid AS l2 FROM lineitem l2 WHERE {D15}"],
    l4=[f"""SELECT s.rowid AS s, l.rowid AS l FROM supplier s, lineitem l WHERE s_suppkey = l_suppkey AND {D15}
            AND s_suppkey IN (SELECT s_suppkey FROM ans)""",
        # MAX keeps only the group that attains the maximum; that group is a SUM, so all of its rows
        f"SELECT l2.rowid AS l2 FROM lineitem l2 WHERE {D15} AND l_suppkey IN (SELECT s_suppkey FROM ans)"])

SPEC[16] = dict(
    inst={"ps": ("partsupp", "TRUE"),
          "p": ("part", "p_brand <> 'Brand#45' AND p_type NOT LIKE 'MEDIUM POLISHED%' "
                        "AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)"),
          "s": ("supplier", C16)},
    l3=[f"""SELECT ps.rowid AS ps, p.rowid AS p FROM {PP16}
            AND ps_suppkey NOT IN (SELECT s_suppkey FROM supplier WHERE {C16})""",
        f"SELECT s.rowid AS s FROM supplier s WHERE {C16} AND s_suppkey IN (SELECT ps_suppkey FROM {PP16})"],
    l4=None)

SPEC[17] = dict(
    inst={"l": ("lineitem", "TRUE"), "p": ("part", P17), "l2": ("lineitem", "TRUE")},
    l3=[f"SELECT l.rowid AS l, p.rowid AS p FROM lineitem l, part p WHERE p_partkey = l_partkey AND {P17}",
        f"SELECT l2.rowid AS l2 FROM lineitem l2 WHERE l_partkey IN (SELECT p_partkey FROM part WHERE {P17})"],
    l4=[f"""SELECT l.rowid AS l, p.rowid AS p FROM lineitem l, part p
            WHERE p_partkey = l_partkey AND {P17} AND {A17}""",
        # AVG depends on the whole group, for the parts that still have an outer row
        f"""SELECT l2.rowid AS l2 FROM lineitem l2 WHERE l_partkey IN (
                SELECT l_partkey FROM lineitem l, part p WHERE p_partkey = l_partkey AND {P17} AND {A17})"""])

SPEC[18] = dict(
    inst={"c": ("customer", "TRUE"), "o": ("orders", "TRUE"), "l": ("lineitem", "TRUE"),
          "l2": ("lineitem", "TRUE")},
    l3=["""SELECT c.rowid AS c, o.rowid AS o, l.rowid AS l FROM customer c, orders o, lineitem l
           WHERE c_custkey = o_custkey AND o_orderkey = l_orderkey""",
        "SELECT l2.rowid AS l2 FROM lineitem l2 WHERE l_orderkey IN (SELECT o_orderkey FROM orders)"],
    l4=["""SELECT c.rowid AS c, o.rowid AS o, l.rowid AS l FROM customer c, orders o, lineitem l
           WHERE c_custkey = o_custkey AND o_orderkey = l_orderkey
           AND o_orderkey IN (SELECT o_orderkey FROM ans)""",
        "SELECT l2.rowid AS l2 FROM lineitem l2 WHERE l_orderkey IN (SELECT o_orderkey FROM ans)"])

SPEC[19] = dict(
    inst={"l": ("lineitem", "l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON'"),
          "p": ("part", "p_brand IN ('Brand#12', 'Brand#23', 'Brand#34')")},
    l3=[f"SELECT l.rowid AS l, p.rowid AS p FROM lineitem l, part p WHERE {Q19PRED}"],
    l4=None)

SPEC[20] = dict(
    inst={"s": ("supplier", "TRUE"), "n": ("nation", "n_name = 'CANADA'"), "ps": ("partsupp", "TRUE"),
          "p": ("part", "p_name LIKE 'forest%'"), "l": ("lineitem", D20)},
    l3=[f"SELECT s.rowid AS s, n.rowid AS n, ps.rowid AS ps, p.rowid AS p FROM {J20}",
        f"""SELECT l.rowid AS l FROM lineitem l WHERE {D20}
            AND (l_partkey, l_suppkey) IN (SELECT ps_partkey, ps_suppkey FROM {J20})"""],
    l4=[f"SELECT s.rowid AS s, n.rowid AS n, ps.rowid AS ps, p.rowid AS p FROM {J20} AND {A20}",
        f"""SELECT l.rowid AS l FROM lineitem l WHERE {D20}
            AND (l_partkey, l_suppkey) IN (SELECT ps_partkey, ps_suppkey FROM {J20} AND {A20})"""])

SPEC[21] = dict(
    inst={"s": ("supplier", "TRUE"), "l1": ("lineitem", "l_receiptdate > l_commitdate"),
          "o": ("orders", "o_orderstatus = 'F'"), "n": ("nation", "n_name = 'SAUDI ARABIA'"),
          "l2": ("lineitem", "TRUE"), "l3": ("lineitem", "l_receiptdate > l_commitdate")},
    l3=[f"""SELECT s.rowid AS s, l1.rowid AS l1, o.rowid AS o, n.rowid AS n, l2.rowid AS l2
            FROM {CAND21} AND {ANTI21}""",
        # anti-join inner: rows that match an outer row passing everything else
        f"SELECT l3.rowid AS l3 FROM lineitem l3, {CAND21} AND {L3J21}"],
    l4=[f"""SELECT s.rowid AS s, l1.rowid AS l1, o.rowid AS o, n.rowid AS n, l2.rowid AS l2
            FROM {CAND21} AND {ANTI21} AND s_name IN (SELECT s_name FROM ans)""",
        f"""SELECT l3.rowid AS l3 FROM lineitem l3, {CAND21} AND {L3J21}
            AND s_name IN (SELECT s_name FROM ans)"""])

SPEC[22] = dict(
    inst={"c": ("customer", PRE22), "c2": ("customer", f"c_acctbal > 0.00 AND {PRE22}"), "o": ("orders", "TRUE")},
    l3=[f"""SELECT c.rowid AS c FROM customer c WHERE {PRE22}
            AND NOT EXISTS (SELECT * FROM orders WHERE o_custkey = c_custkey)""",
        f"SELECT c2.rowid AS c2 FROM customer c2 WHERE c_acctbal > 0.00 AND {PRE22}",
        f"SELECT o.rowid AS o FROM orders o WHERE o_custkey IN (SELECT c_custkey FROM customer WHERE {PRE22})"],
    l4=[f"""SELECT c.rowid AS c FROM customer c WHERE {PRE22} AND {AVG22}
            AND NOT EXISTS (SELECT * FROM orders WHERE o_custkey = c_custkey)""",
        f"SELECT c2.rowid AS c2 FROM customer c2 WHERE c_acctbal > 0.00 AND {PRE22}",
        f"""SELECT o.rowid AS o FROM orders o WHERE o_custkey IN (
                SELECT c_custkey FROM customer WHERE {PRE22} AND {AVG22})"""])
