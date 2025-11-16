from pyspark.sql import functions as F
from pyspark.sql.functions import col


def apply_business_logic(df):
    """
    Apply simple, clear business rules for fraud detection.
    Works with the corrected schema from main.py.
    """

    
    # RULE 1 – Reward only if transaction exists and is success
    
    df = df.withColumn(
        "rule_txn_success",
        F.when(
            (col("transaction_id").isNotNull()) &
            (col("transaction_status") == "Success"),
            F.lit(1)
        ).otherwise(0)
    )

    # RULE 2 – Referral should not be from the same phone number
    # (fraud if referrer & referee share phone)

    df = df.withColumn(
        "rule_same_phone",
        F.when(
            (col("referrer_phone") == col("referee_phone")),
            F.lit(1)
        ).otherwise(0)
    )

    # RULE 3 – Reward only after referral timestamp exists

    df = df.withColumn(
        "rule_valid_referral_time",
        F.when(col("referral_at_ts").isNotNull(), 1).otherwise(0)
    )

    # RULE 4 – Reward granted only if log exists

    df = df.withColumn(
        "rule_has_reward_log",
        F.when(col("reward_granted_at").isNotNull(), 1).otherwise(0)
    )

    # FINAL BUSINESS LOGIC FLAG

    df = df.withColumn(
        "is_business_logic_valid",
        F.when(
            (col("rule_txn_success") == 1) &
            (col("rule_same_phone") == 0) &
            (col("rule_valid_referral_time") == 1),
            F.lit(1)
        ).otherwise(0)
    )

    return df
