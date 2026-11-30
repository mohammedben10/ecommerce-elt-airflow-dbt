"""Create .env from .env.example and fill in a valid Airflow FERNET_KEY.

Usage:
    python scripts/init_env.py
"""

from pathlib import Path
import secrets

try:
    from cryptography.fernet import Fernet
except ImportError:  # cryptography ships with Airflow, not always with plain Python
    Fernet = None

ROOT = Path(__file__).resolve().parent.parent
env_path = ROOT / ".env"
example_path = ROOT / ".env.example"

if env_path.exists():
    print(f"{env_path.name} already exists — leaving it untouched.")
    raise SystemExit(0)

text = example_path.read_text(encoding="utf-8")

if Fernet is not None:
    text = text.replace("your_generated_fernet_key", Fernet.generate_key().decode())
else:
    text = text.replace("your_generated_fernet_key", secrets.token_urlsafe(32))
    print("cryptography not installed — set FERNET_KEY manually after install.")

text = text.replace("change_me", secrets.token_urlsafe(32))
env_path.write_text(text, encoding="utf-8")
print(f"Created {env_path}")
