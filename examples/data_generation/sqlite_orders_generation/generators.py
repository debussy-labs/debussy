"""The functions that sqlite_orders_generation names in its YAML.

Each one is called for every row with a ``random.Random`` seeded for that row, the values
of the columns declared before its own, and the ``params`` of the YAML. A function draws
from that generator only, so that every run gives the same data.
"""

import datetime as dt

NOTES = {
    "web": ["Wrap it as a gift.", "Leave it with the neighbor at number {n}."],
    "app": ["Send a message {n} minutes before.", "The bell does not work."],
    "phone": ["Call after {n} pm.", "Asked for a printed receipt."],
}


def email(random, row, domain):
    """An address with the first and the last name, and the number of the row."""
    first, *_, last = row["name"].lower().replace(".", "").split()
    return f"{first}.{last}{row['customer_id']}@{domain}"


def code(random, row):
    """Such as ORD-20260101-000123."""
    return f"ORD-{row['created_at']:%Y%m%d}-{row['order_id']:06d}"


def deliver_on(random, row, most_days):
    """A day after the order."""
    return row["created_at"].date() + dt.timedelta(days=random.randint(1, most_days))


def note(random, row):
    """What the customer asked for, by the channel; most ask for nothing."""
    if random.random() < 0.7:
        return None
    return random.choice(NOTES[row["channel"]]).format(n=random.randint(2, 9))
