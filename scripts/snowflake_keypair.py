"""Make an RSA key pair so dbt can log in to Snowflake without a browser or password.

Why: Snowflake trial accounts require MFA for password logins, and "externalbrowser"
only works when the account uses a SAML single-sign-on provider (error 390190 otherwise).
Key-pair auth is Snowflake's standard for tools like dbt.

    python scripts/snowflake_keypair.py YOUR_SNOWFLAKE_USER

Writes the PRIVATE key to ~/.snowflake/solar_rsa_key.p8 (outside the repo, never commit it)
and prints the ALTER USER statement to run in Snowsight with the PUBLIC key.
"""

import sys
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

user = sys.argv[1] if len(sys.argv) > 1 else "<YOUR_USER>"
target = Path.home() / ".snowflake" / "solar_rsa_key.p8"
target.parent.mkdir(exist_ok=True)

if target.exists():
    key = serialization.load_pem_private_key(target.read_bytes(), password=None)
    print(f"Reusing existing key {target}")
else:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    target.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                         serialization.NoEncryption()))
    print(f"Private key written to {target}")

public_pem = key.public_key().public_bytes(serialization.Encoding.PEM,
                                           serialization.PublicFormat.SubjectPublicKeyInfo).decode()
body = "".join(line for line in public_pem.splitlines() if "-----" not in line)
print("\nRun this in Snowsight:\n")
print(f"ALTER USER {user} SET RSA_PUBLIC_KEY='{body}';\n")
print("Then in PowerShell:")
print(f'  $env:SNOWFLAKE_PRIVATE_KEY_PATH = "{target}"')
print('  $env:SNOWFLAKE_AUTHENTICATOR = "snowflake_jwt"')
