from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, initcap, to_timestamp
from fraud_rules import apply_business_logic


# 1. INIT SPARK

spark = (
    SparkSession.builder
        .appName("ReferralPipeline")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .getOrCreate()
)

# 2. HELPER FUNCTIONS

def load_csv(name):
    """Load CSV from data/ folder"""
    return spark.read.csv(f"data/{name}.csv", header=True, inferSchema=True)


def clean_strings(df):
    """Initcap all string columns except IDs"""
    for c, t in df.dtypes:
        if t == "string" and "id" not in c.lower():
            df = df.withColumn(c, initcap(col(c)))
    return df

# 3. LOAD ALL DATASETS

ref = load_csv("user_referrals")
ref_logs = load_csv("user_referral_logs")
users = load_csv("user_logs")
rewards = load_csv("referral_rewards")
tx = load_csv("paid_transactions")
leads = load_csv("lead_log")
statuses = load_csv("user_referral_statuses")


# 4. BASIC CLEANING

ref = clean_strings(ref)
users = clean_strings(users)
tx = clean_strings(tx)
leads = clean_strings(leads)

# Convert timestamps

ref = ref.withColumn("referral_at_ts", to_timestamp("referral_at"))
ref_logs = ref_logs.withColumn("reward_granted_at", to_timestamp("created_at"))
tx = tx.withColumn("transaction_at_ts", to_timestamp("transaction_at"))
leads = leads.withColumn("lead_created_ts", to_timestamp("created_at"))
users = users.withColumn("membership_expired_ts", to_timestamp("membership_expired_date"))


# 5. JOIN: referral status

ref = ref.join(
    statuses,
    ref.user_referral_status_id == statuses.id,
    "left"
).withColumnRenamed("description", "referral_status") \
 .drop(statuses.id)


# 6. JOIN: rewards

ref = ref.join(
    rewards.withColumnRenamed("created_at", "reward_created_at"),
    ref.referral_reward_id == rewards.id,
    "left"
).drop(rewards.id)


# 7. JOIN: REFERRER USER 

users_referrer = users.withColumnRenamed("user_id", "referrer_match") \
                      .withColumnRenamed("name", "referrer_name") \
                      .withColumnRenamed("phone_number", "referrer_phone") \
                      .withColumnRenamed("homeclub", "referrer_homeclub") \
                      .withColumnRenamed("timezone_homeclub", "referrer_timezone") \
                      .withColumnRenamed("membership_expired_ts", "referrer_membership_expired_ts") \
                      .withColumnRenamed("is_deleted", "referrer_is_deleted")

ref = ref.join(
    users_referrer,
    ref.referrer_id == col("referrer_match"),
    "left"
).drop("referrer_match")


# 8. JOIN: REFEREE USER (rename before join)

users_referee = users.withColumnRenamed("user_id", "referee_match") \
                     .withColumnRenamed("name", "referee_name_u") \
                     .withColumnRenamed("phone_number", "referee_phone_u") \
                     .withColumnRenamed("homeclub", "referee_homeclub") \
                     .withColumnRenamed("timezone_homeclub", "referee_timezone") \
                     .withColumnRenamed("membership_expired_ts", "referee_membership_expired_ts") \
                     .withColumnRenamed("is_deleted", "referee_is_deleted")

ref = ref.join(
    users_referee,
    ref.referee_id == col("referee_match"),
    "left"
).drop("referee_match")

# 9. JOIN: referral logs

ref = ref.join(
    ref_logs.withColumnRenamed("id", "ref_log_id"),
    ref.referral_id == ref_logs.user_referral_id,
    "left"
).drop("user_referral_id")


# 10. JOIN: paid transactions

tx = tx.withColumnRenamed("transaction_id", "tx_id")

ref = ref.join(
    tx,
    ref.transaction_id == tx.tx_id,
    "left"
).drop("tx_id")


# 11. JOIN: lead log (joining referee_id -> lead_id)

ref = ref.join(
    leads.withColumnRenamed("id", "lead_table_id"),
    ref.referee_id == leads.lead_id,
    "left"
)


# 12. REFERRAL SOURCE CATEGORY

ref = ref.withColumn(
    "referral_source_category",
    F.when(col("referral_source") == "User Sign Up", "Online")
     .when(col("referral_source") == "Draft Transaction", "Offline")
     .when(col("referral_source") == "Lead", col("source_category"))
     .otherwise("Unknown")
)


# 13. APPLY BUSINESS LOGIC

ref = apply_business_logic(ref)

# 14. FINAL SELECT (only unique referee_name column)

out = ref.select(
    "referral_id",
    "referral_source",
    "referral_source_category",
    "referral_at_ts",
    "referrer_id",
    "referrer_name",
    "referrer_phone",
    "referrer_homeclub",
    "referee_id",

    # preferred priority: referee_name from user_logs, fallback original
    
    F.coalesce("referee_name_u", "referee_name").alias("referee_name"),
    F.coalesce("referee_phone_u", "referee_phone").alias("referee_phone"),
    "referral_status",
    "transaction_id",
    "transaction_status",
    "transaction_at_ts",
    "transaction_location",
    "transaction_type",
    "reward_granted_at",
    "is_business_logic_valid"
)



# 15. SAVE OUTPUT

out.coalesce(1).write.csv("output/final_report.csv", header=True, mode="overwrite")

spark.stop()
