#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
#
# Convert the raw IMDb CSV files to Parquet:
#
#   ./benchmarks/convert_imdb.sh <input-directory> <output-directory>
#
# By default, the script runs the release-nonlto `datafusion-cli` binary
# through Cargo. Set DATAFUSION_CLI to override the command, for example:
#
#   DATAFUSION_CLI="cargo run --profile release-nonlto -p datafusion-cli --" \
#       ./benchmarks/convert_imdb.sh benchmarks/data/imdb benchmarks/data/imdb
#
# The input directory must contain one CSV file for each IMDb table. The
# output directory receives one Parquet file for each table.

set -euo pipefail

if [[ $# -ne 2 ]]; then
    echo "Usage: $0 <input-directory> <output-directory>" >&2
    exit 1
fi

input_dir=$1
output_dir=$2

if [[ -n "${DATAFUSION_CLI:-}" ]]; then
    read -r -a datafusion_cli <<< "${DATAFUSION_CLI}"
else
    datafusion_cli=(cargo run --profile release-nonlto -p datafusion-cli --)
fi

sql_file=$(mktemp)
trap 'rm -f "${sql_file}"' EXIT

# Print the SQL schema for an IMDb table.
schema() {
    case "$1" in
        aka_name)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
person_id INT NOT NULL,
name VARCHAR,
imdb_index VARCHAR,
name_pcode_cf VARCHAR,
name_pcode_nf VARCHAR,
surname_pcode VARCHAR,
md5sum VARCHAR
SQL
            ;;
        aka_title)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
movie_id INT NOT NULL,
title VARCHAR,
imdb_index VARCHAR,
kind_id INT NOT NULL,
production_year INT,
phonetic_code VARCHAR,
episode_of_id INT,
season_nr INT,
episode_nr INT,
note VARCHAR,
md5sum VARCHAR
SQL
            ;;
        cast_info)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
person_id INT NOT NULL,
movie_id INT NOT NULL,
person_role_id INT,
note VARCHAR,
nr_order INT,
role_id INT NOT NULL
SQL
            ;;
        char_name)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
name VARCHAR NOT NULL,
imdb_index VARCHAR,
imdb_id INT,
name_pcode_nf VARCHAR,
surname_pcode VARCHAR,
md5sum VARCHAR
SQL
            ;;
        comp_cast_type)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
kind VARCHAR NOT NULL
SQL
            ;;
        company_name)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
name VARCHAR NOT NULL,
country_code VARCHAR,
imdb_id INT,
name_pcode_nf VARCHAR,
name_pcode_sf VARCHAR,
md5sum VARCHAR
SQL
            ;;
        company_type)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
kind VARCHAR
SQL
            ;;
        complete_cast)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
movie_id INT,
subject_id INT NOT NULL,
status_id INT NOT NULL
SQL
            ;;
        info_type)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
info VARCHAR NOT NULL
SQL
            ;;
        keyword)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
keyword VARCHAR NOT NULL,
phonetic_code VARCHAR
SQL
            ;;
        kind_type)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
kind VARCHAR
SQL
            ;;
        link_type)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
link VARCHAR NOT NULL
SQL
            ;;
        movie_companies)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
movie_id INT NOT NULL,
company_id INT NOT NULL,
company_type_id INT NOT NULL,
note VARCHAR
SQL
            ;;
        movie_info_idx)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
movie_id INT NOT NULL,
info_type_id INT NOT NULL,
info VARCHAR NOT NULL,
note VARCHAR
SQL
            ;;
        movie_keyword)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
movie_id INT NOT NULL,
keyword_id INT NOT NULL
SQL
            ;;
        movie_link)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
movie_id INT NOT NULL,
linked_movie_id INT NOT NULL,
link_type_id INT NOT NULL
SQL
            ;;
        name)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
name VARCHAR NOT NULL,
imdb_index VARCHAR,
imdb_id INT,
gender VARCHAR,
name_pcode_cf VARCHAR,
name_pcode_nf VARCHAR,
surname_pcode VARCHAR,
md5sum VARCHAR
SQL
            ;;
        role_type)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
role VARCHAR NOT NULL
SQL
            ;;
        title)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
title VARCHAR NOT NULL,
imdb_index VARCHAR,
kind_id INT NOT NULL,
production_year INT,
imdb_id INT,
phonetic_code VARCHAR,
episode_of_id INT,
season_nr INT,
episode_nr INT,
series_years VARCHAR,
md5sum VARCHAR
SQL
            ;;
        movie_info)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
movie_id INT NOT NULL,
info_type_id INT NOT NULL,
info VARCHAR NOT NULL,
note VARCHAR
SQL
            ;;
        person_info)
            cat <<'SQL'
id INT UNSIGNED NOT NULL,
person_id INT NOT NULL,
info_type_id INT NOT NULL,
info VARCHAR NOT NULL,
note VARCHAR
SQL
            ;;
        *)
            echo "Unknown IMDb table: $1" >&2
            return 1
            ;;
    esac
}

tables=(
    aka_name
    aka_title
    cast_info
    char_name
    comp_cast_type
    company_name
    company_type
    complete_cast
    info_type
    keyword
    kind_type
    link_type
    movie_companies
    movie_info_idx
    movie_keyword
    movie_link
    name
    role_type
    title
    movie_info
    person_info
)

# Escape a filesystem path for use inside a single-quoted SQL string literal.
sql_literal() {
    printf "%s" "$1" | sed "s/'/''/g"
}

input_dir_sql=$(sql_literal "${input_dir}")
output_dir_sql=$(sql_literal "${output_dir}")

for table in "${tables[@]}"; do
    columns=$(schema "${table}")
    select_list=
    while read -r column _; do
        if [[ -n "${select_list}" ]]; then
            select_list+=", "
        fi
        select_list+="${column}"
    done <<< "${columns}"

    cat >> "${sql_file}" <<SQL
CREATE EXTERNAL TABLE ${table} (
${columns}
) STORED AS CSV LOCATION '${input_dir_sql}/${table}.csv'
OPTIONS (
    'format.has_header' 'false',
    'format.delimiter' ',',
    'format.escape' '\\'
);
COPY (SELECT ${select_list} FROM ${table})
TO '${output_dir_sql}/${table}.parquet'
STORED AS PARQUET;
SQL
done

"${datafusion_cli[@]}" --quiet --file "${sql_file}"
