"""One-time Snowflake setup: runs snowflake/setup.sql and registers keys/rsa_key.pub for key-pair login.

Signs in once with a password from the environment (never stored):
    SNOWFLAKE_PASSWORD='...' .venv/bin/python demo/snowflake_bootstrap.py
"""
import os
from pathlib import Path

import snowflake.connector
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

account, user = os.environ["SNOWFLAKE_ACCOUNT"], os.environ["SNOWFLAKE_USER"]
public_key = "".join(l for l in (ROOT / "keys" / "rsa_key.pub").read_text().splitlines() if "PUBLIC KEY" not in l)
setup = (ROOT / "snowflake" / "setup.sql").read_text()
statements = [s.strip() for s in "\n".join(l.split("--")[0] for l in setup.splitlines()).split(";")]

with snowflake.connector.connect(account=account, user=user, password=os.environ["SNOWFLAKE_PASSWORD"]) as con:
    cur = con.cursor()
    for sql in statements:
        if sql and not sql.upper().startswith("ALTER USER"):
            cur.execute(sql)
            print("ok:", sql.splitlines()[0][:70])
    name = cur.execute("SELECT CURRENT_USER()").fetchone()[0]  # the user name can differ from the login name
    cur.execute(f'ALTER USER "{name}" SET RSA_PUBLIC_KEY = %s', (public_key,))
    print("ok: registered the public key for", name)

with snowflake.connector.connect(account=account, user=user, private_key_file=str(ROOT / "keys" / "rsa_key.p8"),
                                 warehouse="IOT_WH", database="IOT_DB", schema="RAW") as con:
    print("key-pair login works:", con.cursor().execute("SELECT CURRENT_USER(), CURRENT_ACCOUNT()").fetchone())
