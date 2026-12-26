-- =============================================================================
-- VoltTel OCS — Seed Reference Data & 40 Distributed Subscribers
-- =============================================================================

-- Tariff Plans (Replicated on every partition)
INSERT INTO tariff_plans VALUES ('PREPAID_5G',    'Prepaid 5G Flex',       15000, 1200, 20000, 512,  'STANDARD');
INSERT INTO tariff_plans VALUES ('POSTPAID_MAX',  'Postpaid 5G Max',        8000,  700, 15000, 1024, 'GOLD');
INSERT INTO tariff_plans VALUES ('ENTERPRISE_VIP','Enterprise Slice VIP',   5000,  400, 12000, 2048, 'PLATINUM');
INSERT INTO tariff_plans VALUES ('IOT_FLEET',     'IoT Connected Fleet',    3000,  500, 18000, 256,  'BASIC');

-- PCRF Policy Rules (Dynamically toggled live during interviews!)
INSERT INTO policy_rules VALUES ('BURST_THROTTLE',    '60s Burst Velocity Throttle', 'ALL',   'BURST_EVENTS',      6,       'THROTTLE',  1, 'Throttle QoS when a subscriber sends >6 charging requests within 60 seconds.');
INSERT INTO policy_rules VALUES ('BURST_BLOCK',       '60s Severe Burst Block',      'ALL',   'BURST_EVENTS',      12,      'BLOCK',     1, 'Hard-block session when a subscriber exceeds 12 charging requests within 60 seconds.');
INSERT INTO policy_rules VALUES ('IMPOSSIBLE_TRAVEL', 'Impossible Travel / SIM-Box', 'ALL',   'IMPOSSIBLE_TRAVEL', 1,       'BLOCK',     1, 'Block when the same IMSI switches country within the 60s TTL window.');
INSERT INTO policy_rules VALUES ('ROAMING_SURCHARGE', 'Roaming Dynamic Surcharge',   'ALL',   'ROAMING_CHECK',     1,       'SURCHARGE', 1, 'Apply tariff roaming multiplier bps when connected to a foreign tower.');
INSERT INTO policy_rules VALUES ('ROAMING_BLOCK',     'Global Roaming Kill-Switch',  'ALL',   'ROAMING_BLOCK',     1,       'BLOCK',     0, 'Optional kill-switch: immediately block all roaming charging requests cluster-wide.');
INSERT INTO policy_rules VALUES ('LOW_BALANCE_GUARD', 'Low Wallet Throttle Guard',   'DATA',  'LOW_BALANCE',       5000000, 'THROTTLE',  1, 'Throttle data speed when wallet balance drops below $5.00.');

-- Cell Tower Grid (Home + International Roaming)
INSERT INTO cell_towers VALUES ('US-WEST-01',  'San Francisco', 'US', 0, 10000);
INSERT INTO cell_towers VALUES ('US-WEST-02',  'Seattle',       'US', 0,  8500);
INSERT INTO cell_towers VALUES ('US-EAST-01',  'New York',      'US', 0, 12000);
INSERT INTO cell_towers VALUES ('US-SOUTH-01', 'Austin',        'US', 0,  7500);
INSERT INTO cell_towers VALUES ('JP-TOK-01',   'Tokyo',         'JP', 1,  9000);
INSERT INTO cell_towers VALUES ('UK-LON-01',   'London',        'UK', 1,  9500);
INSERT INTO cell_towers VALUES ('SG-SIN-01',   'Singapore',     'SG', 1,  8000);
INSERT INTO cell_towers VALUES ('BR-SAO-01',   'Sao Paulo',     'BR', 1,  6500);

-- 40 Subscribers (IDs 1001..1040) evenly hash-distributed across partitions
INSERT INTO subscribers VALUES (1001, '+14155551001', '310410000001001', 'Aarav Mehta',       'POSTPAID_MAX',   50000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1002, '+14155551002', '310410000001002', 'Elena Rostova',     'ENTERPRISE_VIP', 95000000, 26214400, 36000, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1003, '+14155551003', '310410000001003', 'Marcus Vance',      'PREPAID_5G',     25000000,  5242880,  7200, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-02',  'US', NOW);
INSERT INTO subscribers VALUES (1004, '+14155551004', '310410000001004', 'Priya Nair',        'POSTPAID_MAX',   42000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-SOUTH-01', 'US', NOW);
INSERT INTO subscribers VALUES (1005, '+14155551005', '310410000001005', 'Liam O''Connor',    'PREPAID_5G',     18000000,  4194304,  5400, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1006, '+14155551006', '310410000001006', 'Sofia Alvarez',     'ENTERPRISE_VIP', 88000000, 26214400, 36000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1007, '+14155551007', '310410000001007', 'Kenji Takahashi',   'POSTPAID_MAX',   60000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1008, '+14155551008', '310410000001008', 'Hannah Kim',        'PREPAID_5G',      4200000,  1048576,  3600, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1009, '+14155551009', '310410000001009', 'Noah Patel',        'IOT_FLEET',      35000000,  8388608, 10000, 0, 0, 1, 0, 'ACTIVE', 'US-SOUTH-01', 'US', NOW);
INSERT INTO subscribers VALUES (1010, '+14155551010', '310410000001010', 'Amira Hassan',      'POSTPAID_MAX',   48000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-02',  'US', NOW);
INSERT INTO subscribers VALUES (1011, '+14155551011', '310410000001011', 'Lucas Meyer',       'PREPAID_5G',     22000000,  5242880,  7200, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1012, '+14155551012', '310410000001012', 'Chloe Dubois',      'ENTERPRISE_VIP',110000000, 26214400, 36000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1013, '+14155551013', '310410000001013', 'Mateo Silva',       'POSTPAID_MAX',   54000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-SOUTH-01', 'US', NOW);
INSERT INTO subscribers VALUES (1014, '+14155551014', '310410000001014', 'Zoe Chen',          'IOT_FLEET',      31000000,  8388608, 10000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-02',  'US', NOW);
INSERT INTO subscribers VALUES (1015, '+14155551015', '310410000001015', 'Ethan Brooks',      'PREPAID_5G',     19000000,  4194304,  5400, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1016, '+14155551016', '310410000001016', 'Ananya Rao',        'POSTPAID_MAX',   46000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1017, '+14155551017', '310410000001017', 'Daniel Park',       'ENTERPRISE_VIP', 78000000, 26214400, 36000, 0, 0, 1, 0, 'ACTIVE', 'US-SOUTH-01', 'US', NOW);
INSERT INTO subscribers VALUES (1018, '+14155551018', '310410000001018', 'Maya Lin',          'PREPAID_5G',     15000000,  5242880,  7200, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-02',  'US', NOW);
INSERT INTO subscribers VALUES (1019, '+14155551019', '310410000001019', 'Oliver Grant',      'POSTPAID_MAX',   52000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1020, '+14155551020', '310410000001020', 'Isabella Torres',   'IOT_FLEET',      29000000,  8388608, 10000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1021, '+14155551021', '310410000001021', 'Rohan Kapoor',      'POSTPAID_MAX',   44000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-SOUTH-01', 'US', NOW);
INSERT INTO subscribers VALUES (1022, '+14155551022', '310410000001022', 'Emily Watson',      'PREPAID_5G',     27000000,  5242880,  7200, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1023, '+14155551023', '310410000001023', 'Victor Rossi',      'ENTERPRISE_VIP', 92000000, 26214400, 36000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-02',  'US', NOW);
INSERT INTO subscribers VALUES (1024, '+14155551024', '310410000001024', 'Nadia Ivanova',     'POSTPAID_MAX',   57000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1025, '+14155551025', '310410000001025', 'Arjun Singh',       'IOT_FLEET',      40000000,  8388608, 10000, 0, 0, 1, 0, 'ACTIVE', 'US-SOUTH-01', 'US', NOW);
INSERT INTO subscribers VALUES (1026, '+14155551026', '310410000001026', 'Grace Bennett',     'PREPAID_5G',     16000000,  5242880,  7200, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1027, '+14155551027', '310410000001027', 'Samuel Mensah',     'POSTPAID_MAX',   49000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-02',  'US', NOW);
INSERT INTO subscribers VALUES (1028, '+14155551028', '310410000001028', 'Aiko Sato',         'ENTERPRISE_VIP', 86000000, 26214400, 36000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1029, '+14155551029', '310410000001029', 'Benjamin Foster',   'PREPAID_5G',     21000000,  5242880,  7200, 0, 0, 1, 0, 'ACTIVE', 'US-SOUTH-01', 'US', NOW);
INSERT INTO subscribers VALUES (1030, '+14155551030', '310410000001030', 'Kavya Iyer',        'POSTPAID_MAX',   53000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1031, '+14155551031', '310410000001031', 'Gabriel Morales',   'IOT_FLEET',      33000000,  8388608, 10000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-02',  'US', NOW);
INSERT INTO subscribers VALUES (1032, '+14155551032', '310410000001032', 'Freya Lindqvist',   'ENTERPRISE_VIP',102000000, 26214400, 36000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1033, '+14155551033', '310410000001033', 'Tariq Al-Mansoor',  'POSTPAID_MAX',   47000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-SOUTH-01', 'US', NOW);
INSERT INTO subscribers VALUES (1034, '+14155551034', '310410000001034', 'Clara Novak',       'PREPAID_5G',     24000000,  5242880,  7200, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1035, '+14155551035', '310410000001035', 'Diego Fernandez',   'POSTPAID_MAX',   51000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-02',  'US', NOW);
INSERT INTO subscribers VALUES (1036, '+14155551036', '310410000001036', 'Sora Watanabe',     'IOT_FLEET',      37000000,  8388608, 10000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1037, '+14155551037', '310410000001037', 'Leila Benali',      'ENTERPRISE_VIP', 90000000, 26214400, 36000, 0, 0, 1, 0, 'ACTIVE', 'US-SOUTH-01', 'US', NOW);
INSERT INTO subscribers VALUES (1038, '+14155551038', '310410000001038', 'Jack Reynolds',     'PREPAID_5G',     17500000,  5242880,  7200, 0, 0, 1, 0, 'ACTIVE', 'US-EAST-01',  'US', NOW);
INSERT INTO subscribers VALUES (1039, '+14155551039', '310410000001039', 'Meera Joshi',       'POSTPAID_MAX',   55000000, 10485760, 18000, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-02',  'US', NOW);
INSERT INTO subscribers VALUES (1040, '+14155551040', '310410000001040', 'Henry Zhao',        'PREPAID_5G',      3500000,  1048576,  3600, 0, 0, 1, 0, 'ACTIVE', 'US-WEST-01',  'US', NOW);
