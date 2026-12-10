"""Prepare the AWS overlay context from separately downloaded, pinned RDS roots."""
import argparse
import base64
import binascii
import hashlib
import re
import ssl
import subprocess
from pathlib import Path


SOURCE_ROOT = Path(__file__).resolve().parents[1]
OVERLAY_DOCKERFILE = SOURCE_ROOT / "infra/terraform/demo/image/Dockerfile"
TRUSTSTORE = "https://truststore.pki.rds.amazonaws.com"
ROOT_SHA256 = {
    "us-east-1": "e4ce41d069f4bdcdb714259058961ee42ed18cf2bf627a3d647aff25437d4b68",
    "ap-south-1": "ff6a599c9e966b146a57725e1d9a19c72f5f08407f0a2d3350aa9ae9212339b8",
    "ap-southeast-2": "742db53f2f8970ec4c7801784763c519d5485b197023ec4bb55526125469654a",
}
BUNDLE_SHA256 = "c3a593c70d5b4e020aae0902696cf32f056f6319c5783e377bfa28ee7b306588"
PEM = re.compile(
    rb"-----BEGIN CERTIFICATE-----\s+(.*?)\s+-----END CERTIFICATE-----",
    re.S,
)


class CertificateError(ValueError):
    """The acquisition or pin verification failed."""


def download_region(region):
    url = f"{TRUSTSTORE}/{region}/{region}-bundle.pem"
    try:
        result = subprocess.run(
            ["curl", "--disable", "--fail", "--silent", "--show-error",
             "--proto", "=https", "--tlsv1.2", "--connect-timeout", "5",
             "--max-time", "30", "--max-filesize", "131072",
             "--write-out", "\n%{http_code}", url],
            capture_output=True, check=True, timeout=35,
        )
    except (OSError, subprocess.SubprocessError):
        raise CertificateError(f"Could not download the AWS RDS bundle for {region}.") from None
    body, _, status = result.stdout.rpartition(b"\n")
    if status != b"200" or not 0 < len(body) <= 131072:
        raise CertificateError(f"Unexpected AWS RDS bundle response for {region}.")
    return body


def verified_bundle():
    roots = []
    for region, expected in ROOT_SHA256.items():
        try:
            certificates = [
                base64.b64decode(b"".join(pem.split()), validate=True)
                for pem in PEM.findall(download_region(region))
            ]
        except binascii.Error:
            raise CertificateError(f"Invalid AWS RDS certificate encoding for {region}.") from None
        matches = [der for der in certificates if hashlib.sha256(der).hexdigest() == expected]
        if len(matches) != 1:
            raise CertificateError(f"Expected exactly one pinned AWS RDS root for {region}.")
        roots.append(ssl.DER_cert_to_PEM_cert(matches[0]).encode("ascii"))
    bundle = b"".join(roots)
    if hashlib.sha256(bundle).hexdigest() != BUNDLE_SHA256:
        raise CertificateError("AWS RDS bundle checksum mismatch.")
    return bundle


def prepare_context(destination):
    destination = destination.resolve()
    if destination.is_relative_to(SOURCE_ROOT) or destination.exists():
        raise CertificateError("Choose a new overlay context directory outside the source tree.")
    dockerfile = OVERLAY_DOCKERFILE.read_bytes()
    bundle = verified_bundle()
    destination.mkdir(mode=0o700)
    (destination / "Dockerfile").write_bytes(dockerfile)
    certificate = destination / "rds-ca.pem"
    certificate.write_bytes(bundle)
    certificate.chmod(0o444)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="new context directory outside the checkout")
    args = parser.parse_args()
    try:
        prepare_context(args.destination)
    except CertificateError as error:
        parser.exit(1, f"{error}\n")
    except OSError:
        parser.exit(1, "Could not prepare the AWS overlay context.\n")
    print(f"Verified AWS RDS bundle SHA-256: {BUNDLE_SHA256}")


if __name__ == "__main__":
    main()
