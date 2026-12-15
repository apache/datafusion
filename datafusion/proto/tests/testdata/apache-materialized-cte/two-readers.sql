-- SPDX-License-Identifier: Apache-2.0
-- SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
-- SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements


WITH c AS MATERIALIZED (
                SELECT v, v + 3 AS n FROM (VALUES (1), (2), (3)) t(v)
            ) SELECT sum(b.n) AS total FROM c a JOIN c b ON a.v = b.v WHERE a.v <= 2;
