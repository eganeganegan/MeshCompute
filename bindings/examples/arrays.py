"""Run every rank concurrently: python arrays.py private-config.json."""

import json
import sys
import meshcompute as mesh

config = json.load(open(sys.argv[1]))
group = mesh.group(**config)
# Every rank calls the same operations; ownership is capacity-weighted.
a = group.full((4, 4), 2.0, precision="f64")
b = a.T
print(group.rank, b.norm(), b.gather())
a.close()
b.close()
group.finish()
