-- SPDX-License-Identifier: Apache-2.0
-- SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
-- SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements


WITH c AS MATERIALIZED (
                SELECT v, v + 3 AS n FROM (VALUES (1), (2), (3)) t(v) WHERE random() < 2
            ) SELECT count(*) AS n FROM c;
