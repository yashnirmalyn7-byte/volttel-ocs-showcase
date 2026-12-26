package com.volttel.util;

import com.volttel.model.Models.*;

import java.util.List;

public final class SeedData {
    private SeedData() {}

    public static final List<TariffPlan> TARIFF_PLANS = List.of(
        new TariffPlan("PREPAID_5G",     "Prepaid 5G Flex",      15000, 1200, 20000,  512, "STANDARD"),
        new TariffPlan("POSTPAID_MAX",   "Postpaid 5G Max",       8000,  700, 15000, 1024, "GOLD"),
        new TariffPlan("ENTERPRISE_VIP", "Enterprise Slice VIP",  5000,  400, 12000, 2048, "PLATINUM"),
        new TariffPlan("IOT_FLEET",      "IoT Connected Fleet",   3000,  500, 18000,  256, "BASIC")
    );

    public static final List<CellTower> CELL_TOWERS = List.of(
        new CellTower("US-WEST-01",  "San Francisco", "US", false, 10000),
        new CellTower("US-WEST-02",  "Seattle",       "US", false,  8500),
        new CellTower("US-EAST-01",  "New York",      "US", false, 12000),
        new CellTower("US-SOUTH-01", "Austin",        "US", false,  7500),
        new CellTower("JP-TOK-01",   "Tokyo",         "JP", true,   9000),
        new CellTower("UK-LON-01",   "London",        "UK", true,   9500),
        new CellTower("SG-SIN-01",   "Singapore",     "SG", true,   8000),
        new CellTower("BR-SAO-01",   "Sao Paulo",     "BR", true,   6500)
    );

    public static final List<String> HOME_TOWERS = List.of("US-WEST-01", "US-WEST-02", "US-EAST-01", "US-SOUTH-01");
    public static final List<String> ROAM_TOWERS = List.of("JP-TOK-01", "UK-LON-01", "SG-SIN-01", "BR-SAO-01");

    public static final List<PolicyRule> POLICY_RULES = List.of(
        new PolicyRule("BURST_THROTTLE",    "60s Burst Velocity Throttle", "ALL",  "BURST_EVENTS",      6,       "THROTTLE",  true,  "Throttle QoS when a subscriber sends >6 charging requests within 60 seconds."),
        new PolicyRule("BURST_BLOCK",       "60s Severe Burst Block",      "ALL",  "BURST_EVENTS",      12,      "BLOCK",     true,  "Hard-block session when a subscriber exceeds 12 charging requests within 60 seconds."),
        new PolicyRule("IMPOSSIBLE_TRAVEL", "Impossible Travel / SIM-Box", "ALL",  "IMPOSSIBLE_TRAVEL", 1,       "BLOCK",     true,  "Block when the same IMSI switches country within the 60s TTL window."),
        new PolicyRule("ROAMING_SURCHARGE", "Roaming Dynamic Surcharge",   "ALL",  "ROAMING_CHECK",     1,       "SURCHARGE", true,  "Apply tariff roaming multiplier bps when connected to a foreign tower."),
        new PolicyRule("ROAMING_BLOCK",     "Global Roaming Kill-Switch",  "ALL",  "ROAMING_BLOCK",     1,       "BLOCK",     false, "Optional kill-switch: immediately block all roaming charging requests cluster-wide."),
        new PolicyRule("LOW_BALANCE_GUARD", "Low Wallet Throttle Guard",   "DATA", "LOW_BALANCE",       5000000, "THROTTLE",  true,  "Throttle data speed when wallet balance drops below $5.00.")
    );

    public record SeedSub(long id, String name, String plan, long walletMicros, long dataKb, long voiceSec, String tower, String country) {}

    public static final List<SeedSub> SUBSCRIBERS = List.of(
        new SeedSub(1001, "Aarav Mehta",      "POSTPAID_MAX",   50_000_000L, 10_485_760L, 18000, "US-WEST-01",  "US"),
        new SeedSub(1002, "Elena Rostova",    "ENTERPRISE_VIP", 95_000_000L, 26_214_400L, 36000, "US-EAST-01",  "US"),
        new SeedSub(1003, "Marcus Vance",     "PREPAID_5G",     25_000_000L,  5_242_880L,  7200, "US-WEST-02",  "US"),
        new SeedSub(1004, "Priya Nair",       "POSTPAID_MAX",   42_000_000L, 10_485_760L, 18000, "US-SOUTH-01", "US"),
        new SeedSub(1005, "Liam O'Connor",    "PREPAID_5G",     18_000_000L,  4_194_304L,  5400, "US-EAST-01",  "US"),
        new SeedSub(1006, "Sofia Alvarez",    "ENTERPRISE_VIP", 88_000_000L, 26_214_400L, 36000, "US-WEST-01",  "US"),
        new SeedSub(1007, "Kenji Takahashi",  "POSTPAID_MAX",   60_000_000L, 10_485_760L, 18000, "US-WEST-01",  "US"),
        new SeedSub(1008, "Hannah Kim",       "PREPAID_5G",      4_200_000L,  1_048_576L,  3600, "US-EAST-01",  "US"),
        new SeedSub(1009, "Noah Patel",       "IOT_FLEET",      35_000_000L,  8_388_608L, 10000, "US-SOUTH-01", "US"),
        new SeedSub(1010, "Amira Hassan",     "POSTPAID_MAX",   48_000_000L, 10_485_760L, 18000, "US-WEST-02",  "US"),
        new SeedSub(1011, "Lucas Meyer",      "PREPAID_5G",     22_000_000L,  5_242_880L,  7200, "US-EAST-01",  "US"),
        new SeedSub(1012, "Chloe Dubois",     "ENTERPRISE_VIP",110_000_000L, 26_214_400L, 36000, "US-WEST-01",  "US"),
        new SeedSub(1013, "Mateo Silva",      "POSTPAID_MAX",   54_000_000L, 10_485_760L, 18000, "US-SOUTH-01", "US"),
        new SeedSub(1014, "Zoe Chen",         "IOT_FLEET",      31_000_000L,  8_388_608L, 10000, "US-WEST-02",  "US"),
        new SeedSub(1015, "Ethan Brooks",     "PREPAID_5G",     19_000_000L,  4_194_304L,  5400, "US-EAST-01",  "US"),
        new SeedSub(1016, "Ananya Rao",       "POSTPAID_MAX",   46_000_000L, 10_485_760L, 18000, "US-WEST-01",  "US"),
        new SeedSub(1017, "Daniel Park",      "ENTERPRISE_VIP", 78_000_000L, 26_214_400L, 36000, "US-SOUTH-01", "US"),
        new SeedSub(1018, "Maya Lin",         "PREPAID_5G",     15_000_000L,  5_242_880L,  7200, "US-WEST-02",  "US"),
        new SeedSub(1019, "Oliver Grant",     "POSTPAID_MAX",   52_000_000L, 10_485_760L, 18000, "US-EAST-01",  "US"),
        new SeedSub(1020, "Isabella Torres",  "IOT_FLEET",      29_000_000L,  8_388_608L, 10000, "US-WEST-01",  "US"),
        new SeedSub(1021, "Rohan Kapoor",     "POSTPAID_MAX",   44_000_000L, 10_485_760L, 18000, "US-SOUTH-01", "US"),
        new SeedSub(1022, "Emily Watson",     "PREPAID_5G",     27_000_000L,  5_242_880L,  7200, "US-EAST-01",  "US"),
        new SeedSub(1023, "Victor Rossi",     "ENTERPRISE_VIP", 92_000_000L, 26_214_400L, 36000, "US-WEST-02",  "US"),
        new SeedSub(1024, "Nadia Ivanova",    "POSTPAID_MAX",   57_000_000L, 10_485_760L, 18000, "US-WEST-01",  "US"),
        new SeedSub(1025, "Arjun Singh",      "IOT_FLEET",      40_000_000L,  8_388_608L, 10000, "US-SOUTH-01", "US"),
        new SeedSub(1026, "Grace Bennett",    "PREPAID_5G",     16_000_000L,  5_242_880L,  7200, "US-EAST-01",  "US"),
        new SeedSub(1027, "Samuel Mensah",    "POSTPAID_MAX",   49_000_000L, 10_485_760L, 18000, "US-WEST-02",  "US"),
        new SeedSub(1028, "Aiko Sato",        "ENTERPRISE_VIP", 86_000_000L, 26_214_400L, 36000, "US-WEST-01",  "US"),
        new SeedSub(1029, "Benjamin Foster",  "PREPAID_5G",     21_000_000L,  5_242_880L,  7200, "US-SOUTH-01", "US"),
        new SeedSub(1030, "Kavya Iyer",       "POSTPAID_MAX",   53_000_000L, 10_485_760L, 18000, "US-EAST-01",  "US"),
        new SeedSub(1031, "Gabriel Morales",  "IOT_FLEET",      33_000_000L,  8_388_608L, 10000, "US-WEST-02",  "US"),
        new SeedSub(1032, "Freya Lindqvist",  "ENTERPRISE_VIP",102_000_000L, 26_214_400L, 36000, "US-WEST-01",  "US"),
        new SeedSub(1033, "Tariq Al-Mansoor", "POSTPAID_MAX",   47_000_000L, 10_485_760L, 18000, "US-SOUTH-01", "US"),
        new SeedSub(1034, "Clara Novak",      "PREPAID_5G",     24_000_000L,  5_242_880L,  7200, "US-EAST-01",  "US"),
        new SeedSub(1035, "Diego Fernandez",  "POSTPAID_MAX",   51_000_000L, 10_485_760L, 18000, "US-WEST-02",  "US"),
        new SeedSub(1036, "Sora Watanabe",    "IOT_FLEET",      37_000_000L,  8_388_608L, 10000, "US-WEST-01",  "US"),
        new SeedSub(1037, "Leila Benali",     "ENTERPRISE_VIP", 90_000_000L, 26_214_400L, 36000, "US-SOUTH-01", "US"),
        new SeedSub(1038, "Jack Reynolds",    "PREPAID_5G",     17_500_000L,  5_242_880L,  7200, "US-EAST-01",  "US"),
        new SeedSub(1039, "Meera Joshi",      "POSTPAID_MAX",   55_000_000L, 10_485_760L, 18000, "US-WEST-02",  "US"),
        new SeedSub(1040, "Henry Zhao",       "PREPAID_5G",      3_500_000L,  1_048_576L,  3600, "US-WEST-01",  "US")
    );
}
