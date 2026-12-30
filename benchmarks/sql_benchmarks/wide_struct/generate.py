#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

"""Write SQL that generates the three wide_struct Parquet datasets."""

import argparse
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="New dataset directory")
    args = parser.parse_args()
    output = args.output.resolve()
    if output.exists():
        parser.error(f"{output} already exists; choose a new directory")
    output.mkdir(parents=True)
    suite = Path(__file__).resolve().parent
    query = (suite / "query.sql").read_text()
    load = (suite / "load.sql").read_text()

    with (output / "setup.sql").open("w") as setup:
        setup.write("SET datafusion.execution.target_partitions = 1;\n")
        setup.write("SET datafusion.runtime.memory_limit = '512M';\n")
        for case, width, matching in [
            ("narrow_evolving", 16, False),
            ("wide_evolving", 4096, False),
            ("wide_matching", 4096, True),
        ]:
            directory = output / case
            (directory / "data").mkdir(parents=True)
            location = str(directory / "data").replace("'", "''") + "/"
            registration = load.replace(
                "${DATA_DIR}/wide_struct/${CASE}/data/", location
            )
            (directory / "query.sql").write_text(registration + "\n" + query)
            for file in range(16):
                fields = []
                for field in range(width):
                    if not matching and field != 0 and field % 2 != file % 2:
                        continue
                    value = (
                        "'v' || CAST(value % 3 AS VARCHAR)"
                        if field == 0
                        else f"CAST(value + {field} AS VARCHAR)"
                    )
                    fields.append(
                        f"'key_{field:04}', "
                        f"CASE WHEN value % 8 = 0 THEN NULL ELSE {value} END"
                    )
                setup.write(
                    f"COPY (SELECT {file * 64} + value AS id, "
                    f"named_struct({', '.join(fields)}) AS attributes "
                    f"FROM range(0, 64)) TO '{location}part_{file:03}.parquet' "
                    "STORED AS PARQUET;\n"
                )
    print(output / "setup.sql")


if __name__ == "__main__":
    main()
