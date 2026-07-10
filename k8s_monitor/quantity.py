_BINARY_SUFFIXES = {
    "Ki": 2 ** 10,
    "Mi": 2 ** 20,
    "Gi": 2 ** 30,
    "Ti": 2 ** 40,
    "Pi": 2 ** 50,
    "Ei": 2 ** 60,
}

_DECIMAL_SUFFIXES = {
    "k": 10 ** 3,
    "M": 10 ** 6,
    "G": 10 ** 9,
    "T": 10 ** 12,
    "P": 10 ** 15,
    "E": 10 ** 18,
}


def parse_cpu_to_millicores(quantity_str):
    if quantity_str.endswith("n"):
        return round(float(quantity_str[:-1]) / 1_000_000)
    if quantity_str.endswith("u"):
        return round(float(quantity_str[:-1]) / 1_000)
    if quantity_str.endswith("m"):
        return round(float(quantity_str[:-1]))
    return round(float(quantity_str) * 1000)


def parse_memory_to_bytes(quantity_str):
    for suffix, multiplier in _BINARY_SUFFIXES.items():
        if quantity_str.endswith(suffix):
            return float(quantity_str[: -len(suffix)]) * multiplier
    for suffix, multiplier in _DECIMAL_SUFFIXES.items():
        if quantity_str.endswith(suffix):
            return float(quantity_str[: -len(suffix)]) * multiplier
    return float(quantity_str)


def parse_memory_to_mib(quantity_str):
    return parse_memory_to_bytes(quantity_str) / (2 ** 20)
