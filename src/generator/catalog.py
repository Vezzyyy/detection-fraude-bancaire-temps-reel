"""Catalogue de référentiels réalistes (villes, catégories, noms, échelles)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ScaleConfig:
    total_tx: int
    num_customers: int
    num_merchants: int
    num_pre_blacklisted: int
    ring_clusters: int
    mule_clusters: int
    contagion_clusters: int
    carding_bursts: int
    travel_pairs: int


SCALES: dict[str, ScaleConfig] = {
    "small": ScaleConfig(
        total_tx=20_000,
        num_customers=650,
        num_merchants=100,
        num_pre_blacklisted=6,
        ring_clusters=40,
        mule_clusters=30,
        contagion_clusters=40,
        carding_bursts=35,
        travel_pairs=90,
    ),
    "medium": ScaleConfig(
        total_tx=100_000,
        num_customers=1_500,
        num_merchants=220,
        num_pre_blacklisted=15,
        ring_clusters=180,
        mule_clusters=130,
        contagion_clusters=180,
        carding_bursts=160,
        travel_pairs=420,
    ),
    "large": ScaleConfig(
        total_tx=500_000,
        num_customers=5_000,
        num_merchants=450,
        num_pre_blacklisted=40,
        ring_clusters=800,
        mule_clusters=600,
        contagion_clusters=800,
        carding_bursts=750,
        travel_pairs=2_000,
    ),
}

CITIES: list[tuple[str, str, float, float]] = [
    ("Casablanca", "MA", 33.5731, -7.5898),
    ("Rabat", "MA", 34.0209, -6.8416),
    ("Marrakech", "MA", 31.6295, -7.9811),
    ("Tangier", "MA", 35.7595, -5.8340),
    ("Paris", "FR", 48.8566, 2.3522),
    ("Lyon", "FR", 45.7640, 4.8357),
    ("Madrid", "ES", 40.4168, -3.7038),
    ("London", "GB", 51.5072, -0.1276),
    ("Berlin", "DE", 52.5200, 13.4050),
    ("Amsterdam", "NL", 52.3676, 4.9041),
    ("Milan", "IT", 45.4642, 9.1900),
    ("Dubai", "AE", 25.2048, 55.2708),
    ("New York", "US", 40.7128, -74.0060),
    ("Montreal", "CA", 45.5017, -73.5673),
    ("Tokyo", "JP", 35.6762, 139.6503),
    ("Singapore", "SG", 1.3521, 103.8198),
    ("Sao Paulo", "BR", -23.5505, -46.6333),
    ("Lagos", "NG", 6.5244, 3.3792),
]

# Paires garantissant > 5 000 km pour le scénario "voyage impossible"
DISTANT_CITY_PAIRS: list[tuple[tuple[str, str, float, float], tuple[str, str, float, float]]] = [
    (CITIES[0], CITIES[12]),  # Casablanca <-> New York
    (CITIES[1], CITIES[14]),  # Rabat <-> Tokyo
    (CITIES[4], CITIES[15]),  # Paris <-> Singapore
    (CITIES[4], CITIES[12]),  # Paris <-> New York
    (CITIES[6], CITIES[14]),  # Madrid <-> Tokyo
    (CITIES[7], CITIES[16]),  # London <-> Sao Paulo
    (CITIES[0], CITIES[15]),  # Casablanca <-> Singapore
    (CITIES[8], CITIES[16]),  # Berlin <-> Sao Paulo
]

MERCHANT_CATEGORIES: list[str] = [
    "GROCERY",
    "ECOMMERCE",
    "TRAVEL",
    "RESTAURANT",
    "FUEL",
    "ELECTRONICS",
    "LUXURY",
    "TELECOM",
    "GAMING",
    "PHARMACY",
    "CRYPTO_EXCHANGE",
    "UTILITIES",
]

FIRST_NAMES = [
    "Amine", "Salma", "Youssef", "Kenza", "Mehdi", "Ines", "Karim", "Nadia",
    "Omar", "Sofia", "Tariq", "Lina", "Hugo", "Camille", "Lucas", "Chloe",
    "Claire", "Adam", "Sara", "Hamza", "Rania", "Bilal", "Zineb", "Walid",
]

LAST_NAMES = [
    "Benali", "El Amrani", "Tazi", "Bennani", "Idrissi", "Chraibi", "Berrada",
    "Mansouri", "Ouazzani", "Fassi", "Martin", "Bernard", "Dupont", "Laurent",
    "Moreau", "Lefevre", "Garcia", "Rossi", "Muller", "Alaoui",
]

ID_DOC_TYPES = ["PASSPORT", "NATIONAL_ID", "RESIDENCE_PERMIT"]
CHANNELS = ["CARD", "TRANSFER", "MOBILE", "ATM"]
