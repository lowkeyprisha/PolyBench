"""Vocabulary for the synthetic dataset: geography, names, catalog taxonomy, text.

All brand names are invented. Email domains use the reserved .example TLD and the
example.com/net/org domains (RFC 2606), so no generated address can belong to a
real person. Names include accented letters (stored as UTF-8 on every engine) and
apostrophes/spaces, which exercise the bulk loaders' quoting.
"""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass

# ---------------------------------------------------------------------------------
# Countries: code, weight (per-mille of users), currency, postal pattern, name pool.
# Postal patterns: '#' digit, '@' uppercase letter, anything else literal.
# ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class Country:
    code: str
    weight: int
    currency: str
    postal: str
    names: str
    cities: tuple[str, ...]


COUNTRIES: tuple[Country, ...] = (
    Country("US", 300, "USD", "#####", "anglo", (
        "New York", "Los Angeles", "Chicago", "Houston", "Phoenix", "Philadelphia", "San Antonio",
        "San Diego", "Dallas", "Austin", "Seattle", "Denver", "Boston", "Atlanta", "Miami",
        "Portland", "Minneapolis", "Nashville")),
    Country("IN", 110, "INR", "######", "indian", (
        "Mumbai", "Delhi", "Bengaluru", "Hyderabad", "Chennai", "Kolkata", "Pune", "Ahmedabad",
        "Jaipur", "Lucknow")),
    Country("GB", 80, "GBP", "@@# #@@", "anglo", (
        "London", "Manchester", "Birmingham", "Leeds", "Glasgow", "Liverpool", "Bristol",
        "Edinburgh", "Sheffield", "Cardiff")),
    Country("DE", 80, "EUR", "#####", "german", (
        "Berlin", "Hamburg", "München", "Köln", "Frankfurt am Main", "Stuttgart", "Düsseldorf",
        "Leipzig", "Dresden", "Nürnberg")),
    Country("BR", 70, "BRL", "#####-###", "lusophone", (
        "São Paulo", "Rio de Janeiro", "Brasília", "Salvador", "Fortaleza", "Belo Horizonte",
        "Curitiba", "Recife", "Porto Alegre", "Manaus")),
    Country("FR", 60, "EUR", "#####", "french", (
        "Paris", "Marseille", "Lyon", "Toulouse", "Nice", "Nantes", "Strasbourg", "Montpellier",
        "Bordeaux", "Lille")),
    Country("JP", 50, "JPY", "###-####", "japanese", (
        "Tokyo", "Osaka", "Yokohama", "Nagoya", "Sapporo", "Fukuoka", "Kobe", "Kyoto", "Kawasaki",
        "Sendai")),
    Country("CA", 50, "CAD", "@#@ #@#", "anglo", (
        "Toronto", "Montréal", "Vancouver", "Calgary", "Edmonton", "Ottawa", "Winnipeg",
        "Québec City", "Hamilton", "Halifax")),
    Country("ES", 40, "EUR", "#####", "hispanic", (
        "Madrid", "Barcelona", "Valencia", "Sevilla", "Zaragoza", "Málaga", "Murcia", "Palma",
        "Bilbao", "Alicante")),
    Country("IT", 40, "EUR", "#####", "italian", (
        "Roma", "Milano", "Napoli", "Torino", "Palermo", "Genova", "Bologna", "Firenze", "Bari",
        "Venezia")),
    Country("AU", 40, "AUD", "####", "anglo", (
        "Sydney", "Melbourne", "Brisbane", "Perth", "Adelaide", "Gold Coast", "Canberra",
        "Newcastle", "Hobart", "Darwin")),
    Country("MX", 40, "MXN", "#####", "hispanic", (
        "Ciudad de México", "Guadalajara", "Monterrey", "Puebla", "Tijuana", "León", "Mérida",
        "Querétaro", "Cancún", "Toluca")),
    Country("NL", 25, "EUR", "#### @@", "dutch", (
        "Amsterdam", "Rotterdam", "Den Haag", "Utrecht", "Eindhoven", "Groningen", "Tilburg",
        "Almere", "Breda", "Nijmegen")),
    Country("SE", 15, "SEK", "### ##", "nordic", (
        "Stockholm", "Göteborg", "Malmö", "Uppsala", "Västerås", "Örebro", "Linköping",
        "Helsingborg")),
)
assert sum(c.weight for c in COUNTRIES) == 1000


def city_weights(n: int) -> list[int]:
    """Bigger cities first: a gentle Zipf-like split of a country's users."""
    return [1200 // (i + 3) for i in range(n)]


# ---------------------------------------------------------------------------------
# Name pools (romanized where the native script is not Latin).
# ---------------------------------------------------------------------------------
NAME_POOLS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "anglo": (
        ("James", "Mary", "John", "Patricia", "Robert", "Jennifer", "Michael", "Linda", "William",
         "Elizabeth", "David", "Barbara", "Richard", "Susan", "Joseph", "Jessica", "Thomas", "Sarah",
         "Charles", "Karen", "Christopher", "Nancy", "Daniel", "Lisa", "Matthew", "Emily", "Anthony",
         "Olivia", "Mark", "Sophia", "Liam", "Ava", "Noah", "Chloe", "Ethan", "Grace"),
        ("Smith", "Johnson", "Williams", "Brown", "Jones", "Miller", "Davis", "Wilson", "Anderson",
         "Taylor", "Thomas", "Moore", "Jackson", "Martin", "Lee", "Thompson", "White", "Harris",
         "Clark", "Lewis", "Robinson", "Walker", "Young", "Allen", "King", "Wright", "Scott", "Hill",
         "Green", "Adams", "Baker", "Nelson", "Carter", "Mitchell", "Campbell", "O'Brien", "Murphy",
         "Kelly"),
    ),
    "indian": (
        ("Aarav", "Vivaan", "Aditya", "Arjun", "Sai", "Reyansh", "Krishna", "Ishaan", "Rohan",
         "Vikram", "Rahul", "Amit", "Priya", "Ananya", "Diya", "Aadhya", "Isha", "Kavya", "Saanvi",
         "Meera", "Pooja", "Neha", "Sneha", "Lakshmi", "Riya", "Divya"),
        ("Sharma", "Verma", "Gupta", "Patel", "Singh", "Kumar", "Reddy", "Nair", "Iyer", "Rao",
         "Mehta", "Joshi", "Desai", "Chopra", "Malhotra", "Banerjee", "Mukherjee", "Das", "Pillai",
         "Menon", "Agarwal", "Bhat", "Kapoor", "Shah"),
    ),
    "german": (
        ("Lukas", "Leon", "Finn", "Jonas", "Paul", "Felix", "Maximilian", "Elias", "Jürgen", "Stefan",
         "Michael", "Thomas", "Anna", "Emma", "Mia", "Hannah", "Lea", "Sophie", "Lena", "Katharina",
         "Julia", "Sabine", "Ursula", "Jörg"),
        ("Müller", "Schmidt", "Schneider", "Fischer", "Weber", "Meyer", "Wagner", "Becker", "Schulz",
         "Hoffmann", "Schäfer", "Koch", "Bauer", "Richter", "Klein", "Wolf", "Schröder", "Neumann",
         "Schwarz", "Zimmermann", "Braun", "Krüger", "Hofmann", "Hartmann"),
    ),
    "french": (
        ("Gabriel", "Louis", "Raphaël", "Jules", "Adam", "Lucas", "Léo", "Hugo", "Arthur", "Nathan",
         "François", "Étienne", "Emma", "Jade", "Louise", "Alice", "Chloé", "Léa", "Manon", "Inès",
         "Camille", "Hélène", "Céline", "Margaux"),
        ("Martin", "Bernard", "Dubois", "Thomas", "Robert", "Richard", "Petit", "Durand", "Leroy",
         "Moreau", "Simon", "Laurent", "Lefèvre", "Michel", "David", "Bertrand", "Roux", "Vincent",
         "Fournier", "Morel", "Girard", "André", "Mercier", "Dupont"),
    ),
    "hispanic": (
        ("Santiago", "Mateo", "Sebastián", "Leonardo", "Diego", "Alejandro", "Daniel", "José", "Juan",
         "Carlos", "Luis", "Miguel", "Sofía", "Valentina", "Isabella", "Camila", "María", "Lucía",
         "Ximena", "Fernanda", "Gabriela", "Paula", "Elena", "Carmen"),
        ("García", "Rodríguez", "Martínez", "Hernández", "López", "González", "Pérez", "Sánchez",
         "Ramírez", "Torres", "Flores", "Rivera", "Gómez", "Díaz", "Morales", "Jiménez", "Ruiz",
         "Álvarez", "Romero", "Navarro", "Castillo", "Ortiz", "Vargas", "Muñoz"),
    ),
    "lusophone": (
        ("Miguel", "Arthur", "Heitor", "Bernardo", "Davi", "Gabriel", "Pedro", "Lucas", "João",
         "Rafael", "Gustavo", "Matheus", "Helena", "Alice", "Laura", "Manuela", "Valentina", "Sophia",
         "Isabela", "Luísa", "Júlia", "Beatriz", "Mariana", "Ana"),
        ("Silva", "Santos", "Oliveira", "Souza", "Rodrigues", "Ferreira", "Alves", "Pereira", "Lima",
         "Gomes", "Costa", "Ribeiro", "Martins", "Carvalho", "Almeida", "Lopes", "Soares",
         "Fernandes", "Vieira", "Barbosa", "Rocha", "Dias", "Nascimento", "Araújo"),
    ),
    "italian": (
        ("Leonardo", "Francesco", "Alessandro", "Lorenzo", "Mattia", "Andrea", "Gabriele",
         "Riccardo", "Tommaso", "Niccolò", "Giuseppe", "Marco", "Sofia", "Giulia", "Aurora", "Alice",
         "Ginevra", "Emma", "Giorgia", "Beatrice", "Chiara", "Francesca", "Elena", "Martina"),
        ("Rossi", "Russo", "Ferrari", "Esposito", "Bianchi", "Romano", "Colombo", "Ricci", "Marino",
         "Greco", "Bruno", "Gallo", "Conti", "De Luca", "Mancini", "Costa", "Giordano", "Rizzo",
         "Lombardi", "Moretti", "Barbieri", "Fontana", "Santoro", "Mariani"),
    ),
    "dutch": (
        ("Daan", "Sem", "Lucas", "Levi", "Finn", "Milan", "Bram", "Jesse", "Thijs", "Ruben", "Lars",
         "Sven", "Emma", "Julia", "Mila", "Tess", "Sophie", "Zoë", "Sara", "Nora", "Fenna", "Lotte",
         "Anouk", "Sanne"),
        ("de Jong", "Jansen", "de Vries", "van den Berg", "van Dijk", "Bakker", "Janssen", "Visser",
         "Smit", "Meijer", "de Boer", "Mulder", "de Groot", "Bos", "Vos", "Peters", "Hendriks",
         "van Leeuwen", "Dekker", "Brouwer", "de Wit", "Dijkstra", "Smits", "de Graaf"),
    ),
    "japanese": (
        ("Haruto", "Sota", "Yuto", "Hayato", "Riku", "Kaito", "Ren", "Takumi", "Hiroshi", "Kenji",
         "Takeshi", "Daiki", "Yui", "Hina", "Sakura", "Aoi", "Yuna", "Rin", "Mio", "Akari", "Yuki",
         "Haruka", "Naomi", "Emi"),
        ("Sato", "Suzuki", "Takahashi", "Tanaka", "Watanabe", "Ito", "Yamamoto", "Nakamura",
         "Kobayashi", "Kato", "Yoshida", "Yamada", "Sasaki", "Yamaguchi", "Matsumoto", "Inoue",
         "Kimura", "Hayashi", "Shimizu", "Yamazaki", "Mori", "Abe", "Ikeda", "Hashimoto"),
    ),
    "nordic": (
        ("Oscar", "William", "Lucas", "Liam", "Elias", "Hugo", "Oliver", "Axel", "Erik", "Lars",
         "Nils", "Johan", "Alice", "Maja", "Elsa", "Astrid", "Wilma", "Freja", "Ebba", "Saga",
         "Ingrid", "Linnea", "Sofia", "Klara"),
        ("Andersson", "Johansson", "Karlsson", "Nilsson", "Eriksson", "Larsson", "Olsson", "Persson",
         "Svensson", "Gustafsson", "Pettersson", "Jonsson", "Jansson", "Hansson", "Bengtsson",
         "Jönsson", "Lindberg", "Jakobsson", "Magnusson", "Lindström", "Olofsson", "Lindqvist",
         "Lindgren", "Berg"),
    ),
}


def email_token(name: str) -> str:
    """ASCII, lower-case, no spaces or punctuation: 'De Luca' -> 'deluca', 'Zoë' -> 'zoe'."""
    folded = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
    token = "".join(ch for ch in folded.lower() if ch.isalnum())
    if not token:
        raise ValueError(f"name {name!r} has no ASCII letters")
    return token


# (domain, weight): everyone draws from the global set, plus their country's provider.
GLOBAL_EMAIL_DOMAINS: tuple[tuple[str, int], ...] = (
    ("example.com", 400), ("example.net", 180), ("example.org", 120),
    ("mail.example", 90), ("inbox.example", 60), ("post.example", 40),
)
REGIONAL_EMAIL_WEIGHT = 110


def regional_domain(country_code: str) -> str:
    return f"mail.{country_code.lower()}.example"


TIER_NAMES = ("standard", "plus", "premium")

# ---------------------------------------------------------------------------------
# Catalog taxonomy. Attribute specs: (key, kind, options):
#   kind "choice": options is a tuple of values;  "range": (lo, hi) inclusive ints;
#   "bool": options unused.
# ---------------------------------------------------------------------------------
COLORS = ("black", "white", "silver", "grey", "navy", "red", "blue", "green", "beige", "pink",
          "yellow", "purple", "orange", "brown")


@dataclass(frozen=True)
class Category:
    name: str
    code: str
    weight: int
    brands: tuple[str, ...]
    nouns: tuple[str, ...]
    prices: tuple[tuple[int, int], ...]  # (price_cents, weight)
    attributes: tuple[tuple[str, str, tuple], ...]
    features: tuple[str, ...]


CATEGORIES: tuple[Category, ...] = (
    Category(
        "Electronics", "ELE", 9,
        ("Voltara", "Lumicore", "Zentrix", "Auralith", "Nexwavo", "Quantiva", "Pixellum", "Sonoryx"),
        ("Headphones", "Earbuds", "Bluetooth Speaker", "Smartwatch", "Tablet", "Laptop Stand",
         "USB-C Hub", "Power Bank", "Webcam", "Mechanical Keyboard", "Wireless Mouse", "Monitor",
         "Router", "E-Reader", "Action Camera", "Soundbar"),
        ((1999, 8), (2999, 10), (4999, 12), (7999, 12), (9999, 12), (14999, 10), (19999, 9),
         (29999, 8), (49999, 6), (79999, 3), (129999, 2)),
        (("color", "choice", ("black", "white", "silver", "grey", "navy")),
         ("warranty_months", "choice", (12, 24, 36)),
         ("weight_g", "range", (80, 2500)),
         ("wireless", "bool", ()),
         ("battery_hours", "range", (4, 60))),
        ("Delivers crisp sound and long battery life.",
         "Pairs instantly with phones, tablets and laptops.",
         "Supports fast charging over USB-C.",
         "Firmware updates add new features over time."),
    ),
    Category(
        "Home & Kitchen", "HOM", 12,
        ("Hearthly", "Casavio", "Nestwell", "Copperleaf", "Brightmoor", "Kitchora", "Dwellon",
         "Saltmarsh"),
        ("Blender", "Coffee Maker", "Air Fryer", "Knife Set", "Cookware Set", "Toaster", "Kettle",
         "Food Processor", "Cutting Board", "Dinnerware Set", "Vacuum Cleaner", "Bed Sheets",
         "Pillow", "Towel Set", "Table Lamp", "Storage Bins"),
        ((999, 6), (1999, 12), (2999, 14), (3999, 12), (5999, 12), (7999, 10), (9999, 8),
         (14999, 6), (24999, 3)),
        (("color", "choice", COLORS),
         ("material", "choice", ("stainless steel", "ceramic", "glass", "bamboo", "cotton",
                                 "cast iron", "plastic")),
         ("width_cm", "range", (10, 80)),
         ("dishwasher_safe", "bool", ())),
        ("Cleans up in seconds and stores neatly.",
         "Built from food-safe materials.",
         "Sized for small kitchens and big families alike.",
         "Energy-efficient operation keeps running costs low."),
    ),
    Category(
        "Books", "BOO", 10,
        ("Inkwell Press", "Larkspur Books", "Northlight Publishing", "Quillmark", "Riverstone House",
         "Paperfox", "Tallgrass Editions", "Wrenfield"),
        ("Novel", "Cookbook", "Biography", "Travel Guide", "Science Book", "History Book",
         "Poetry Collection", "Children's Book", "Graphic Novel", "Self-Help Book", "Textbook",
         "Atlas"),
        ((599, 8), (899, 14), (1299, 18), (1599, 16), (1999, 14), (2499, 10), (3499, 6), (5999, 3)),
        (("format", "choice", ("hardcover", "paperback", "ebook", "audiobook")),
         ("pages", "range", (64, 1100)),
         ("language", "choice", ("en", "es", "de", "fr", "ja", "pt", "it")),
         ("publication_year", "range", (1950, 2025))),
        ("A gripping read from the first page to the last.",
         "Praised by critics and readers alike.",
         "Includes illustrations and a detailed index.",
         "Perfect for gifting or building your library."),
    ),
    Category(
        "Fashion", "FAS", 14,
        ("Threadline", "Marlowe & Finch", "Urbanloom", "Velvetine", "Northstitch", "Cobaltera",
         "Driftwear", "Sablecraft"),
        ("T-Shirt", "Jeans", "Hoodie", "Sneakers", "Jacket", "Dress", "Sweater", "Boots", "Backpack",
         "Scarf", "Belt", "Sunglasses", "Watch", "Cap"),
        ((1499, 8), (1999, 12), (2999, 14), (3999, 14), (4999, 12), (6999, 10), (8999, 8),
         (12999, 5), (19999, 2)),
        (("color", "choice", COLORS),
         ("size", "choice", ("XS", "S", "M", "L", "XL", "XXL")),
         ("material", "choice", ("cotton", "polyester", "wool", "denim", "leather", "linen")),
         ("fit", "choice", ("slim", "regular", "relaxed"))),
        ("Cut for comfort and an easy fit.",
         "Soft, breathable fabric that holds its shape.",
         "Machine washable and quick to dry.",
         "A wardrobe staple that pairs with everything."),
    ),
    Category(
        "Beauty", "BEA", 7,
        ("Lumessa", "Petalwise", "Aurelle", "Glowmint", "Silkroot", "Veloura", "Dewfield",
         "Ambrette"),
        ("Face Serum", "Moisturizer", "Shampoo", "Conditioner", "Lipstick", "Mascara", "Sunscreen",
         "Perfume", "Hair Dryer", "Nail Polish", "Face Mask", "Body Lotion"),
        ((599, 8), (899, 12), (1299, 16), (1799, 16), (2499, 14), (3499, 10), (4999, 6), (8999, 3)),
        (("volume_ml", "choice", (15, 30, 50, 100, 200, 400)),
         ("skin_type", "choice", ("all", "dry", "oily", "combination", "sensitive")),
         ("vegan", "bool", ()),
         ("fragrance_free", "bool", ())),
        ("Dermatologist tested for everyday use.",
         "Lightweight texture that absorbs quickly.",
         "Formulated without parabens or sulfates.",
         "Visible results in as little as two weeks."),
    ),
    Category(
        "Sports & Outdoors", "SPO", 7,
        ("Trailforge", "Summitra", "Peakline", "Kinetiq", "Ridgeway Gear", "Aerostride", "Basecamp Co",
         "Tidebreak"),
        ("Yoga Mat", "Dumbbell Set", "Running Shoes", "Tent", "Sleeping Bag", "Water Bottle",
         "Bike Helmet", "Hiking Backpack", "Resistance Bands", "Jump Rope", "Camping Stove",
         "Fitness Tracker"),
        ((999, 6), (1999, 12), (2999, 14), (4999, 14), (6999, 12), (9999, 10), (14999, 7),
         (24999, 4)),
        (("color", "choice", COLORS),
         ("weight_g", "range", (50, 20000)),
         ("material", "choice", ("nylon", "polyester", "rubber", "aluminium", "steel", "neoprene")),
         ("waterproof", "bool", ())),
        ("Tested in the field by outdoor professionals.",
         "Lightweight and packs down small.",
         "Reinforced at every stress point.",
         "Grippy, durable finish for all conditions."),
    ),
    Category(
        "Toys & Games", "TOY", 6,
        ("Playforge", "Wonderbrick", "Jollytown", "Kiddoverse", "Puzzlewick", "Starling Toys",
         "Tinkerly", "Bumblecraft"),
        ("Building Blocks", "Board Game", "Puzzle", "Action Figure", "Doll", "RC Car", "Plush Toy",
         "Card Game", "Science Kit", "Art Set", "Train Set", "Drone"),
        ((799, 8), (1299, 12), (1999, 16), (2999, 14), (3999, 12), (5999, 9), (7999, 6),
         (12999, 3)),
        (("age_min", "choice", (0, 3, 6, 8, 12, 14)),
         ("pieces", "range", (1, 2000)),
         ("battery_required", "bool", ()),
         ("material", "choice", ("plastic", "wood", "plush", "cardboard", "metal"))),
        ("Encourages creativity and problem solving.",
         "Safety tested to international toy standards.",
         "Hours of fun for the whole family.",
         "Easy to set up, hard to put down."),
    ),
    Category(
        "Grocery", "GRO", 6,
        ("Harvestly", "Goldengrain", "Orchard & Oak", "Purevale", "Fieldnote Foods", "Mapleridge",
         "Sunmeadow", "Hillcrest Pantry"),
        ("Coffee Beans", "Green Tea", "Olive Oil", "Pasta", "Granola", "Dark Chocolate", "Honey",
         "Rice", "Spice Set", "Protein Bar", "Almonds", "Maple Syrup"),
        ((299, 10), (499, 16), (699, 16), (899, 14), (1199, 12), (1599, 9), (2499, 5)),
        (("net_weight_g", "choice", (100, 250, 500, 750, 1000, 2000)),
         ("organic", "bool", ()),
         ("origin", "choice", ("IT", "ES", "BR", "IN", "US", "FR", "JP", "MX")),
         ("shelf_life_days", "range", (30, 720))),
        ("Sourced from small, independent producers.",
         "Resealable packaging keeps it fresh.",
         "No artificial colours or preservatives.",
         "Roasted and packed in small batches."),
    ),
    Category(
        "Health", "HEA", 5,
        ("Vitalis Lab", "Wellbrook", "Nutriva", "Clearpath Health", "Restora", "Medivale", "Purelife",
         "Corewell"),
        ("Multivitamin", "Vitamin D", "Fish Oil", "Protein Powder", "First Aid Kit", "Thermometer",
         "Blood Pressure Monitor", "Electric Toothbrush", "Massage Gun", "Heating Pad"),
        ((799, 10), (1299, 14), (1999, 16), (2999, 14), (3999, 10), (5999, 8), (8999, 5),
         (12999, 3)),
        (("servings", "choice", (30, 60, 90, 120, 180)),
         ("form", "choice", ("tablet", "capsule", "powder", "liquid", "device")),
         ("vegan", "bool", ())),
        ("Manufactured in a certified facility.",
         "Clinically studied ingredients.",
         "Clear dosing instructions included.",
         "Third-party tested for purity."),
    ),
    Category(
        "Automotive", "AUT", 4,
        ("Roadwise", "Torquent", "Autovance", "Gearhaven", "Drivecraft", "Motorline", "Axlebright",
         "Highmile"),
        ("Car Phone Mount", "Dash Cam", "Tire Inflator", "Jump Starter", "Seat Covers", "Floor Mats",
         "Car Vacuum", "Wiper Blades", "Motor Oil", "Car Wax"),
        ((999, 8), (1999, 14), (2999, 14), (4999, 14), (6999, 10), (9999, 8), (14999, 4)),
        (("compatibility", "choice", ("universal", "sedan", "suv", "truck", "motorcycle")),
         ("color", "choice", ("black", "grey", "beige", "red")),
         ("warranty_months", "choice", (6, 12, 24))),
        ("Installs in minutes with no tools.",
         "Engineered for extreme temperatures.",
         "Fits most makes and models.",
         "Keeps your vehicle in top condition."),
    ),
    Category(
        "Office", "OFF", 4,
        ("Deskwell", "Paperline", "Ledgerly", "Workmate Co", "Inkstone", "Clipmark", "Officium",
         "Brightdesk"),
        ("Notebook", "Gel Pens", "Desk Organizer", "Office Chair", "Standing Desk", "Stapler",
         "Label Maker", "Printer Paper", "Whiteboard", "Desk Lamp"),
        ((399, 10), (799, 14), (1299, 14), (1999, 12), (3999, 10), (7999, 8), (19999, 5),
         (39999, 3)),
        (("color", "choice", ("black", "white", "grey", "blue", "red")),
         ("pack_size", "choice", (1, 2, 5, 10, 12, 24, 50)),
         ("material", "choice", ("paper", "plastic", "metal", "wood", "mesh"))),
        ("Keeps your workspace tidy and productive.",
         "Ergonomic design for long working days.",
         "Made from recycled materials.",
         "Built for busy offices and home desks."),
    ),
    Category(
        "Pet Supplies", "PET", 4,
        ("Pawsome", "Tailwise", "Furbridge", "Whiskerly", "Barkhaven", "Petlune", "Snoutly",
         "Featherfield"),
        ("Dog Food", "Cat Litter", "Pet Bed", "Leash", "Chew Toy", "Cat Tree", "Pet Carrier",
         "Aquarium Filter", "Bird Feeder", "Grooming Brush"),
        ((499, 8), (999, 14), (1499, 16), (2499, 14), (3999, 10), (5999, 8), (8999, 4)),
        (("pet_type", "choice", ("dog", "cat", "bird", "fish", "small animal")),
         ("size", "choice", ("S", "M", "L")),
         ("weight_g", "range", (100, 15000))),
        ("Vet-approved and pet-tested.",
         "Durable enough for enthusiastic chewers.",
         "Easy to clean and machine washable.",
         "Keeps your companion happy and healthy."),
    ),
    Category(
        "Garden", "GAR", 4,
        ("Greenhollow", "Bloomfield", "Rootwell", "Terraverde", "Sproutly", "Hedgecraft",
         "Mossbrook", "Sunpatch"),
        ("Garden Hose", "Pruning Shears", "Planter", "Seed Kit", "Lawn Mower", "Watering Can",
         "Compost Bin", "Solar Lights", "Garden Gloves", "Raised Bed"),
        ((799, 8), (1499, 14), (2499, 14), (3999, 12), (5999, 10), (9999, 7), (24999, 4)),
        (("material", "choice", ("steel", "plastic", "wood", "ceramic", "aluminium")),
         ("outdoor_rated", "bool", ()),
         ("weight_g", "range", (200, 40000))),
        ("Weather-resistant for year-round use.",
         "Designed with gardeners, for gardeners.",
         "Rust-proof hardware throughout.",
         "Helps your garden thrive every season."),
    ),
    Category(
        "Tools", "TOO", 3,
        ("Ironclad Works", "Boltmaster", "Trueforge", "Wrenchly", "Steelpoint", "Craftmark",
         "Gritline", "Anvilor"),
        ("Cordless Drill", "Screwdriver Set", "Tool Box", "Tape Measure", "Hammer", "Socket Set",
         "Spirit Level", "Utility Knife", "Work Light", "Multimeter"),
        ((999, 8), (1999, 12), (2999, 14), (4999, 14), (7999, 12), (12999, 8), (19999, 5)),
        (("voltage", "choice", ("none", "12V", "18V", "20V", "230V")),
         ("weight_g", "range", (100, 5000)),
         ("warranty_months", "choice", (12, 24, 36, 60))),
        ("Professional-grade build quality.",
         "Comfortable grip reduces fatigue.",
         "Precision-machined for accuracy.",
         "Backed by a long-term warranty."),
    ),
    Category(
        "Music", "MUS", 2,
        ("Harmonix", "Tonewood Co", "Resonara", "Chordline", "Melodia", "Fretworks", "Soundforge",
         "Cadenza"),
        ("Acoustic Guitar", "Ukulele", "Keyboard Piano", "Guitar Strings", "Microphone",
         "Audio Interface", "Drum Pads", "Capo", "Studio Headphones", "Metronome"),
        ((999, 8), (2499, 12), (4999, 14), (9999, 14), (14999, 12), (24999, 8), (49999, 4)),
        (("color", "choice", ("black", "natural", "sunburst", "white", "red")),
         ("material", "choice", ("spruce", "mahogany", "maple", "plastic", "metal")),
         ("skill_level", "choice", ("beginner", "intermediate", "professional"))),
        ("Rich, balanced tone straight out of the box.",
         "Trusted by working musicians.",
         "Stays in tune through long sessions.",
         "Studio quality at a home-studio price."),
    ),
    Category(
        "Baby", "BAB", 3,
        ("Littlenest", "Cuddlebee", "Tinysprout", "Lullabay", "Snugglekin", "Babybloom", "Wonderwee",
         "Softpaw"),
        ("Diapers", "Baby Wipes", "Stroller", "Car Seat", "Baby Monitor", "Bottle Set", "High Chair",
         "Swaddle Blanket", "Teether", "Play Mat"),
        ((599, 10), (999, 14), (1999, 14), (3999, 12), (7999, 10), (14999, 7), (29999, 4)),
        (("age_months_min", "choice", (0, 3, 6, 9, 12, 18)),
         ("size", "choice", ("newborn", "1", "2", "3", "4", "5")),
         ("hypoallergenic", "bool", ())),
        ("Gentle on delicate skin.",
         "Meets strict child-safety standards.",
         "Designed with tired parents in mind.",
         "Easy to clean, built to last."),
    ),
)
assert sum(c.weight for c in CATEGORIES) == 100
assert len({c.code for c in CATEGORIES}) == len(CATEGORIES)

ADJECTIVES = ("Pro", "Ultra", "Classic", "Essential", "Compact", "Premium", "Eco", "Smart", "Deluxe",
              "Lite", "Max", "Plus", "Original", "Advanced", "Everyday", "Signature", "Studio", "Travel",
              "Heritage", "Urban")
MODEL_LETTERS = "ACEGKMRSTVXZ"

OPENERS = (
    "Designed for everyday use, it balances performance and value.",
    "A customer favourite, built to last and easy to care for.",
    "Thoughtfully engineered with attention to every detail.",
    "Our best-selling design, refreshed for this season.",
    "Made with carefully selected materials and tested for quality.",
    "A versatile choice that fits right into your routine.",
)
CLOSERS = (
    "Backed by our hassle-free returns policy.",
    "Ships in recyclable packaging.",
    "Available in limited quantities.",
    "Rated highly by thousands of verified buyers.",
    "Includes a quick-start guide.",
    "Covered by the manufacturer's warranty.",
)
