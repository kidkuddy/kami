workflow(name = "lease-child", inputs = {"n": "int", "where": "string"}, start = "gate")

state("gate", choice("Ship {n}?"), ship = "shipped", hold = "held")
state("shipped", done("shipped {n} at {where}"))
state("held", fail("held {n}"))
