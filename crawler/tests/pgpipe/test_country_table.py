"""Location -> country table (formats seen on Workday, iCIMS, Greenhouse, Lever,
SuccessFactors, LinkedIn). Add a row here before touching country.py."""
from __future__ import annotations

import pytest

from src.pgpipe.country import classify_country

TABLE: dict[str, tuple[str, ...]] = {
    "US": (
        "US, TX, Austin", "US, CA, San Jose", "US, CA, Santa Clara", "US, WA, Seattle", "US, DE, Newark",
        "US, MT, Helena", "US", "USA", "U.S.", "US-TX-Austin", "US - Remote", "Remote - US", "Remote, US",
        "Remote (US)", "US Remote", "Anywhere in the US", "Austin, TX, US", "Austin, TX", "Austin",
        "New York, NY; Toronto, ON", "San Francisco, CA | London, UK", "Wilmington, DE", "Cambridge, MA",
        "Dublin, OH", "Paris, TX", "Birmingham, AL", "Georgia", "Vancouver, WA", "Melbourne, FL",
        "Panama City, FL", "Moscow, ID", "Chicago, IL", "Denver, CO", "Little Rock, AR", "Boise, ID",
        "Boston, MA", "Springfield, IL", "Remote, NY", "Dallas, TX 75201", "Dallas, US, 75201",
        "New York, New York, United States", "Washington, D.C.", "Los Angeles, CA, Mexico City, Mexico",
        "Naples, FL", "Athens, GA", "Bremen, GA", "Seattle_WA", "Helena, MT, 59601",
        "Dallas/Fort Worth", "Agra, KS", "Gary, IN, 46402", "Remote, IN", "Columbus, IN, 47201", "Valencia, CA",
        "47 New Scotland Avenue Albany, NY", "47 New Scotland Ave, Albany, NY 12208", "Holland, MI",
        "Holland Hospital, Holland, MI", "New Holland, PA", "Poland, OH", "Malta, NY", "North Wales, PA",
    ),
    "IN": (
        "Bengaluru, KA, IN", "IND.Pune", "IN, KA, Bangalore", "IN, KA, Hubballi", "Hubballi, KA, IN",
        "Hubballi, Karnataka", "India, Bengaluru", "Hyderabad", "Hyderabad, TS", "Hyderabad, Telangana, India",
        "Chennai, TN", "Chennai, TN, IN", "Salem, TN, IN", "Remote - India", "Remote - IN", "Kochi, Kerala",
        "Pune, India or London, UK", "Mumbai | New York", "Nashik, MH", "Pune, MH, IN, 411001",
        "Gurgaon, HR", "Bengaluru or Singapore", "IND - Remote", "IN", "Jamnagar", "Ulsoor, IN, 560 008",
    ),
    "EU": (
        "Munich, DE", "Berlin, DE", "Frankfurt am Main, HE, DE", "Walldorf, DE, 69190", "Lyon, FR", "London",
        "London, UK", "UK-London", "UK-Reading", "Dublin, Ireland", "Warsaw, PL", "Zurich, CH", "Remote - EU",
        "EMEA", "Valletta, MT", "Leeds, GB, LS1 4AP", "DEU-Munich", "GBR - Remote", "Barcelona, ES",
        "Cluj-Napoca, RO", "Stockholm, Sweden", "Bonn, DE", "Lagos, PT",
        "Milan, MI, Italy", "Italy, Milan, MI", "Italy, MI", "Milano Italy, MI", "Spain, Barcelona, CT",
        "Italy - Varese, VA", "Palermo, PA, Italy", "North Holland, NH", "Cardiff, Wales", "Edinburgh, Scotland",
        "Holland", "Warsaw, Poland", "Bratislava, SK",
    ),
    "other": (
        "Tel Aviv, IL", "Herzliya, IL", "Toronto, CA", "Toronto, ON", "Toronto, ON, CA", "London, ON",
        "Kelowna, BC, CA", "Montreal, QC", "Vancouver, BC", "Mirabel, Quebec, CA", "Regina, SK",
        "Hyderabad, Sindh, Pakistan", "Hyderabad, PK", "Kochi, Japan", "Bogota, CO", "Buenos Aires, AR",
        "Casablanca, MA", "Jakarta, ID", "Perth, WA, AU", "San Jose, CR", "San Jose, Costa Rica",
        "Singapore, SG", "Tokyo, Japan", "Tbilisi, Georgia", "Dubai, AE", "CAN - Toronto", "Remote",
        "3 Locations", "Remote - Non-US", "Charlottetown, PE", "Remote, EST", "Sao Paulo, BR",
        "CA-Colonsay, SK", "CA-St. John's, NL",
    ),
}


@pytest.mark.parametrize("want, loc", [(c, loc) for c, locs in TABLE.items() for loc in locs])
def test_location_table(want, loc):
    assert classify_country(loc) == want


def test_table_is_big_enough():
    assert sum(map(len, TABLE.values())) >= 60
