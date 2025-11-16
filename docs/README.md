# Referral Fraud Detection Pipeline

This project implements a complete data processing and fraud-detection pipeline for a referral program.  
It is built using **PySpark**, follows clean modular design, and produces a final consolidated report for business users.

---

##  Project Structure

referral_fraud_pipeline/
│
├── scripts/
│ ├── main.py # Main ETL + fraud pipeline
│ ├── profiling.py # Data profiling script
│ ├── fraud_rules.py # Business rules for fraud detection
│
├── data/ # Input CSVs provided in the assignment
│
├── output/
│ ├── profiling_report.csv # Generated after running profiling.py
│ ├── final_report.csv/ # Spark folder containing final output
│
├── docs/
│ ├── README.md # Project documentation (this file)
│ ├── data_dictionary.xlsx # Field-level documentation
│
├── Dockerfile
├── requirements.txt

yaml
Copy code

---

##  How to Run the Project

### 1️ Install Dependencies
Activate a virtual environment and install packages:

```bash
pip install -r requirements.txt
2️ Run Data Profiling (Required)
This generates summary statistics for every input table:

bash
Copy code
python scripts/profiling.py --input data/ --output output/
Output file:

bash
Copy code
output/profiling_report.csv
3️ Run Main Referral Pipeline
bash
Copy code
python scripts/main.py --input data/ --output output/final_report.csv
Spark will generate:

bash
Copy code
output/final_report.csv/part-00000.csv
Rename it (optional) to:

Copy code
final_referral_report.csv
 Business Logic Summary
The fraud detection logic includes rules such as:

Reward only when a successful transaction exists

Referrer and referee must not share the same phone number

Referral timestamp must be valid

Reward log present if the reward was granted

These rules produce a final column:

scss
Copy code
is_business_logic_valid (1 or 0)

Running with Docker

Build:

docker build -t referral-fraud .


Run:

docker run referral-fraud