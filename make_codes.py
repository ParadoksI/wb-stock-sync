codes = [
    "010204794113187321ZUC9RdrHCJMXj\x1d93ftNf",
    "010200899963953721Zd2KIPQftYcGQ\x1d93HFkS",
    "010200282580433521OKHot1KLmezmI\x1d93ntw0",
    "010207063140393621bT9Qh7dUfJsBA\x1d93oXju",
]
with open("data/codes.csv", "w", encoding="utf-8") as f:
    f.write("\n".join(codes))
print("готово, кодов:", len(codes))