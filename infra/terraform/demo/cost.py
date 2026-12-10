"""Itemized offline estimate using public AWS catalog rates."""

import argparse
from decimal import Decimal


MONTH = Decimal(730)
RATES = {
    # Fargate ARM vCPU-hour and GiB-hour, RDS instance-hour, gp3 GB-month,
    # CloudWatch ingestion per GB and archive per GB-month, internet egress per GB.
    "us-east-1": ("0.03238", "0.00356", "0.016", "0.115", "0.50", "0.030", "0.0900"),
    "ap-south-1": ("0.02383", "0.00261", "0.021", "0.131", "0.67", "0.030", "0.1093"),
    "ap-southeast-2": ("0.03885", "0.00426", "0.025", "0.138", "0.67", "0.033", "0.1140"),
}
STANDARD_SQS_REQUEST = Decimal("0.0000004")
STANDARD_ALARM_MONTH = Decimal("0.10")


def line_items(region, hours, *, broker_minutes=0, jobs=1, cloudwatch_alarms=False):
    cpu, memory, rds, disk, logs, archive, internet = map(Decimal, RATES[region])
    app_hours = Decimal(hours)
    month_fraction = app_hours / MONTH
    log_gb = Decimal("1") if hours == 730 else Decimal("0.1")
    broker_hours = Decimal(broker_minutes) / 60
    # Two startup attribute reads per broker process, six empty receives per minute,
    # and one send, receive, and delete per successful small job.
    requests = 4 + broker_minutes * 6 + jobs * 3
    broker = (
        ("Managed broker Fargate vCPU-hours", broker_hours / 2, cpu),
        ("Managed broker Fargate GiB-hours", broker_hours, memory),
        ("Managed broker public IPv4 address-hours", broker_hours, Decimal("0.005")),
        ("Additional Secrets Manager secret-months", 2 * month_fraction, Decimal("0.40")),
        ("Standard SQS requests (first paid tier)", Decimal(requests), STANDARD_SQS_REQUEST),
    ) if broker_minutes else ()
    alarms = (("CloudWatch standard alarm metric-months", 3 * month_fraction, STANDARD_ALARM_MONTH),) if cloudwatch_alarms else ()
    return (
        ("Application Fargate vCPU-hours", app_hours / 2, cpu),
        ("Application Fargate GiB-hours", app_hours, memory),
        ("Bootstrap and migration vCPU-hours", Decimal("0.5"), cpu),
        ("Bootstrap and migration GiB-hours", Decimal("1"), memory),
        ("Public IPv4 address-hours", app_hours + 2, Decimal("0.005")),
        ("Single-AZ RDS instance-hours", app_hours, rds),
        ("RDS gp3 GB-months", 20 * month_fraction, disk),
        ("ECR GB-months", Decimal("0.5") * month_fraction, Decimal("0.10")),
        ("Secrets Manager secret-months", 4 * month_fraction, Decimal("0.40")),
        ("Secrets Manager API calls", Decimal(1000), Decimal("0.000005")),
        ("CloudWatch log GB ingested", log_gb, logs),
        ("CloudWatch archive GB-months (allowance)", log_gb, archive),
        ("Internet egress GB (allowance)", Decimal("0.1"), internet),
        ("Metered cross-zone GB (allowance)", Decimal("0.1"), Decimal("0.01")),
        ("Extra snapshot GB-months", Decimal(0), Decimal("0.095")),
        ("NAT gateways, ALB, and paid VPC endpoints", Decimal(0), Decimal(0)),
        *broker,
        *alarms,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("region", choices=RATES)
    parser.add_argument("hours", type=int, choices=(8, 24, 168, 730))
    parser.add_argument("--broker-minutes", type=int, help="Assumed billed minutes for the one-shot managed broker.")
    parser.add_argument("--jobs", type=int, default=1, help="Successful jobs assumed in the managed SQS request model.")
    parser.add_argument("--cloudwatch-alarms", action="store_true", help="Include three standard queue alarms for the active run.")
    args = parser.parse_args()
    if args.cloudwatch_alarms and args.broker_minutes is None:
        parser.error("Queue alarms require the managed SQS cost scenario.")
    if args.broker_minutes is not None and not 0 < args.broker_minutes <= args.hours * 60:
        parser.error("Broker minutes must be positive and fit within the active run.")
    if args.jobs < 0:
        parser.error("Jobs must be nonnegative.")
    print(f"{args.region}, {args.hours} hours, USD before taxes and credits")
    items = line_items(args.region, args.hours, broker_minutes=args.broker_minutes or 0,
                       jobs=args.jobs, cloudwatch_alarms=args.cloudwatch_alarms)
    for label, quantity, rate in items:
        print(f"{label:<43} {quantity:>11.6f} × {rate:>11.7f} = ${quantity * rate:.6f}")
    total = sum(quantity * rate for _, quantity, rate in items)
    print(f"Total: ${total:.2f}")


if __name__ == "__main__":
    main()
