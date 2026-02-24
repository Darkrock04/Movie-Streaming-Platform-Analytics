"""
Movie Streaming Platform Analytics
Data Generator – generates synthetic CSV data using Faker
Output files written to ../data/ directory
"""

import os
import csv
import random
import uuid
from datetime import datetime, timedelta, date
from faker import Faker

fake = Faker()
random.seed(42)
Faker.seed(42)

# ── Configuration ──────────────────────────────────────────────
NUM_USERS          = 10_000
NUM_MOVIES         = 2_000
NUM_VIEWING_EVENTS = 500_000
NUM_SUBSCRIPTIONS  = 10_000
NUM_REVENUE_ROWS   = 60_000

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'data')
os.makedirs(DATA_DIR, exist_ok=True)

START_DATE = date(2024, 1, 1)
END_DATE   = date(2026, 2, 24)

# ── Reference data ─────────────────────────────────────────────
GENRES = [
    (1, 'Action'),     (2, 'Drama'),      (3, 'Comedy'),
    (4, 'Thriller'),   (5, 'Horror'),     (6, 'Romance'),
    (7, 'Sci-Fi'),     (8, 'Animation'),  (9, 'Documentary'),
    (10, 'Fantasy'),   (11, 'Crime'),     (12, 'Mystery'),
    (13, 'Adventure'), (14, 'Musical'),   (15, 'Biography'),
]

SUBSCRIPTION_TYPES = ['Free', 'Basic', 'Standard', 'Premium']
SUB_WEIGHTS        = [0.25, 0.30, 0.30, 0.15]

DEVICES = [
    ('Mobile', 'Android'),   ('Mobile', 'iOS'),
    ('Tablet', 'Android'),   ('Tablet', 'iOS'),
    ('Desktop', 'Windows'),  ('Desktop', 'macOS'),  ('Desktop', 'Linux'),
    ('Smart TV', 'Tizen'),   ('Smart TV', 'WebOS'),
    ('Console', 'PS5'),      ('Console', 'Xbox'),
]
DEVICE_WEIGHTS = [0.22, 0.18, 0.07, 0.06, 0.15, 0.08, 0.03, 0.09, 0.06, 0.03, 0.03]

COUNTRIES = [
    ('US', 'United States', 'North America'), ('IN', 'India', 'Asia'),
    ('GB', 'United Kingdom', 'Europe'),       ('CA', 'Canada', 'North America'),
    ('DE', 'Germany', 'Europe'),              ('FR', 'France', 'Europe'),
    ('BR', 'Brazil', 'South America'),        ('AU', 'Australia', 'Oceania'),
    ('JP', 'Japan', 'Asia'),                  ('MX', 'Mexico', 'North America'),
    ('KR', 'South Korea', 'Asia'),            ('ES', 'Spain', 'Europe'),
    ('IT', 'Italy', 'Europe'),                ('PL', 'Poland', 'Europe'),
    ('NL', 'Netherlands', 'Europe'),
]
COUNTRY_WEIGHTS = [0.25, 0.18, 0.08, 0.07, 0.06, 0.05, 0.05, 0.04, 0.04, 0.04,
                   0.03, 0.03, 0.03, 0.03, 0.02]

STREAM_QUALITY = ['SD', 'HD', 'FHD', '4K']
STREAM_WEIGHTS = [0.10, 0.40, 0.35, 0.15]

CONTENT_TYPES = ['Movie', 'TV Show', 'Documentary', 'Short Film']
CONTENT_WEIGHTS = [0.55, 0.30, 0.10, 0.05]

LANGUAGES = ['English', 'Hindi', 'Spanish', 'French', 'German', 'Japanese',
             'Korean', 'Portuguese', 'Italian', 'Mandarin']

RATINGS = ['G', 'PG', 'PG-13', 'R', 'NC-17']
RATING_WEIGHTS = [0.10, 0.20, 0.35, 0.30, 0.05]

AGE_GROUPS = {
    (13, 17): 'Teen',
    (18, 24): 'Young Adult',
    (25, 40): 'Adult',
    (41, 60): 'Middle-Aged',
    (61, 90): 'Senior',
}


def random_date(start: date, end: date) -> date:
    delta = (end - start).days
    return start + timedelta(days=random.randint(0, delta))


def age_group(age: int) -> str:
    for (lo, hi), label in AGE_GROUPS.items():
        if lo <= age <= hi:
            return label
    return 'Adult'


def write_csv(filename: str, rows: list, headers: list):
    path = os.path.join(DATA_DIR, filename)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)
    print(f"  ✓ {filename:35s}  {len(rows):>10,} rows  →  {path}")


# ── Generate Genres ────────────────────────────────────────────
def gen_genres():
    rows = [(gid, name, name) for gid, name in GENRES]
    write_csv('genres.csv', rows, ['genre_id', 'genre_name', 'genre_category'])
    return {gid: name for gid, name in GENRES}


# ── Generate Users ─────────────────────────────────────────────
def gen_users():
    rows = []
    user_ids = []
    for i in range(NUM_USERS):
        uid = str(uuid.uuid4())
        user_ids.append(uid)
        age = random.randint(13, 85)
        country_code, country_name, _ = random.choices(COUNTRIES, COUNTRY_WEIGHTS)[0]
        sub = random.choices(SUBSCRIPTION_TYPES, SUB_WEIGHTS)[0]
        reg_date = random_date(START_DATE, END_DATE - timedelta(days=30))
        rows.append([
            uid,
            fake.user_name(),
            fake.email(),
            fake.phone_number()[:15],
            country_name,
            country_code,
            fake.city(),
            age,
            age_group(age),
            random.choice(['Male', 'Female', 'Non-binary']),
            sub,
            reg_date.isoformat(),
            random.choice([True, True, True, False]),
            reg_date.isoformat(),
            '',
            True,
        ])
    write_csv('users.csv', rows, [
        'user_id', 'username', 'email', 'phone', 'country', 'country_code',
        'city', 'age', 'age_group', 'gender', 'subscription_type',
        'registration_date', 'is_active', 'effective_start', 'effective_end', 'is_current'
    ])
    return user_ids


# ── Generate Movies ────────────────────────────────────────────
def gen_movies(genre_map):
    rows = []
    movie_ids = []
    genre_ids = list(genre_map.keys())
    for _ in range(NUM_MOVIES):
        mid = str(uuid.uuid4())
        movie_ids.append(mid)
        gid = random.choice(genre_ids)
        ctype = random.choices(CONTENT_TYPES, CONTENT_WEIGHTS)[0]
        duration = (
            random.randint(80, 210)  if ctype == 'Movie'      else
            random.randint(20, 60)   if ctype == 'TV Show'    else
            random.randint(40, 120)  if ctype == 'Documentary' else
            random.randint(5, 25)
        )
        rows.append([
            mid,
            fake.catch_phrase().title()[:100],
            gid,
            random.randint(1990, 2026),
            fake.name(),
            random.choices(RATINGS, RATING_WEIGHTS)[0],
            round(random.uniform(4.0, 9.5), 1),
            duration,
            random.choice(LANGUAGES),
            ctype,
            random.choice([c[1] for c in COUNTRIES]),
        ])
    write_csv('movies.csv', rows, [
        'movie_id', 'title', 'genre_id', 'release_year', 'director',
        'rating', 'imdb_score', 'duration_minutes', 'language',
        'content_type', 'production_country'
    ])
    return movie_ids


# ── Generate Devices ───────────────────────────────────────────
def gen_devices():
    rows = []
    device_ids = []
    for dtype, os_name in DEVICES:
        did = str(uuid.uuid4())
        device_ids.append((did, dtype, os_name))
        browser = random.choice(['Chrome', 'Safari', 'Firefox', 'Edge', 'App']) if dtype in ('Mobile', 'Tablet', 'Desktop') else 'Native App'
        is_mobile = dtype in ('Mobile', 'Tablet')
        rows.append([did, dtype, os_name, browser, is_mobile])
    write_csv('devices.csv', rows, ['device_id', 'device_type', 'os', 'browser', 'is_mobile'])
    return device_ids


# ── Generate Viewing Events ────────────────────────────────────
def gen_viewing_events(user_ids, movie_ids, device_ids):
    rows = []
    movie_durations = {mid: random.randint(20, 210) for mid in movie_ids}
    for _ in range(NUM_VIEWING_EVENTS):
        uid  = random.choice(user_ids)
        mid  = random.choice(movie_ids)
        did, dtype, _ = random.choice(device_ids)
        country_code, country_name, continent = random.choices(COUNTRIES, COUNTRY_WEIGHTS)[0]
        start_dt = fake.date_time_between(start_date=START_DATE, end_date=END_DATE)
        max_dur  = movie_durations[mid]
        # Realistic viewing: most watch 40–100% of content
        watched_pct = min(100, max(5, random.gauss(70, 20)))
        watched_mins = int(max_dur * watched_pct / 100)
        end_dt = start_dt + timedelta(minutes=watched_mins)
        rows.append([
            str(uuid.uuid4()),
            uid, mid, did,
            country_code, country_name, continent,
            watched_mins,
            round(watched_pct, 2),
            watched_pct >= 90,
            random.choices(STREAM_QUALITY, STREAM_WEIGHTS)[0],
            start_dt.isoformat(),
            end_dt.isoformat(),
            random.randint(0, 5),
            random.randint(0, 10),
        ])
    write_csv('viewing_events.csv', rows, [
        'view_id', 'user_id', 'movie_id', 'device_id',
        'country_code', 'country', 'continent',
        'watch_duration_mins', 'completion_pct', 'is_completed',
        'quality_stream', 'start_time', 'end_time',
        'pause_count', 'buffer_events'
    ])


# ── Generate Subscriptions ─────────────────────────────────────
def gen_subscriptions(user_ids):
    fee_map = {'Free': 0, 'Basic': 8.99, 'Standard': 13.99, 'Premium': 19.99}
    rows = []
    for uid in user_ids:
        sub = random.choices(SUBSCRIPTION_TYPES, SUB_WEIGHTS)[0]
        start_d = random_date(START_DATE, END_DATE - timedelta(days=10))
        end_d = (start_d + timedelta(days=random.randint(30, 365))) if sub != 'Free' else None
        rows.append([
            str(uuid.uuid4()), uid, sub, fee_map[sub],
            True if end_d is None or end_d > END_DATE else False,
            start_d.isoformat(),
            end_d.isoformat() if end_d else '',
            random.choice(['Credit Card', 'PayPal', 'Gift Card', 'UPI', '']),
            random.choice([True, True, False]),
        ])
    write_csv('subscriptions.csv', rows, [
        'subscription_id', 'user_id', 'subscription_type', 'monthly_fee',
        'is_active', 'start_date', 'end_date', 'payment_method', 'auto_renewal'
    ])


# ── Generate Revenue ───────────────────────────────────────────
def gen_revenue(user_ids):
    fee_map = {'Basic': 8.99, 'Standard': 13.99, 'Premium': 19.99}
    rev_types = ['Subscription', 'Rental', 'Purchase', 'Ad Revenue']
    rev_weights = [0.70, 0.12, 0.08, 0.10]
    rows = []
    for _ in range(NUM_REVENUE_ROWS):
        uid = random.choice(user_ids)
        rev_type = random.choices(rev_types, rev_weights)[0]
        sub = random.choices(['Basic', 'Standard', 'Premium'], [0.35, 0.40, 0.25])[0]
        if rev_type == 'Subscription':
            amount = fee_map[sub]
        elif rev_type == 'Rental':
            amount = round(random.uniform(2.99, 5.99), 2)
        elif rev_type == 'Purchase':
            amount = round(random.uniform(7.99, 19.99), 2)
        else:
            amount = round(random.uniform(0.10, 2.50), 2)
        txn_date = random_date(START_DATE, END_DATE)
        rows.append([
            str(uuid.uuid4()), uid, amount, 'USD', rev_type,
            sub if rev_type == 'Subscription' else '',
            random.choices(['Completed', 'Failed', 'Refunded'], [0.93, 0.04, 0.03])[0],
            txn_date.isoformat(),
        ])
    write_csv('revenue.csv', rows, [
        'transaction_id', 'user_id', 'amount', 'currency', 'revenue_type',
        'subscription_type', 'payment_status', 'transaction_date'
    ])


# ── Main ───────────────────────────────────────────────────────
if __name__ == '__main__':
    print("=" * 60)
    print("  Movie Streaming Platform – Data Generator")
    print("=" * 60)
    print(f"\n  Output directory: {os.path.abspath(DATA_DIR)}\n")

    genre_map = gen_genres()
    user_ids  = gen_users()
    movie_ids = gen_movies(genre_map)
    device_ids = gen_devices()
    gen_viewing_events(user_ids, movie_ids, device_ids)
    gen_subscriptions(user_ids)
    gen_revenue(user_ids)

    print(f"\n  {'─'*50}")
    print("  ✅  All datasets generated successfully!")
    print(f"  {'─'*50}\n")
