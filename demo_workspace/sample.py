"""A tiny legacy-style sample used by file tools."""


def old_api(x):
    return x * 2


def process(items):
    result = []
    for item in items:
        result.append(old_api(item))
    return result
