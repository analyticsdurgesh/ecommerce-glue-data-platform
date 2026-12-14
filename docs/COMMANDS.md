# Commands for Windows, Mac and AWS CloudShell

Choose **one** option. CloudShell is the easiest: nothing to install and no keys to set up.

**Before you start**
- Use your own AWS account, one person per account. Two people in one account would overwrite each other.
- Sign in as a user who can create IAM roles (an administrator).
- Some company or training accounts allow only certain regions. If you see `explicit deny in a service control
  policy`, change the region as shown at the end.
- The run costs money: Glue bills per run, and stored files cost a little each month until you delete them.

---

## Option 1: AWS CloudShell (Windows or Mac, in the browser)

1. Sign in to the AWS Console and choose your region at the top right.
2. Click the CloudShell icon `>_` in the top bar and wait for the `$` prompt.
3. Click **Actions**, then **Upload file**, and choose the project zip.
4. Paste this and press Enter:

```
cd ~ && rm -rf ecommerce-glue-project && unzip -q -o ecommerce-glue-project-*.zip && cd ecommerce-glue-project && python3 -m pip install --user -q boto3 pyyaml duckdb && export AWS_PROFILE= && python3 run_all.py
```

5. Check the account and region it prints, then type `yes`.

Keep the tab open until it prints `Done`. If it closes, go back in and run:

```
cd ~/ecommerce-glue-project && export AWS_PROFILE= && python3 run_all.py
```

---

## Option 2: Windows (PowerShell)

Install once: [Python 3.11](https://www.python.org/downloads/) (tick **Add python.exe to PATH**) and
[AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html).

Unzip the project, open the folder in VS Code, open a PowerShell terminal, and run:

```
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
aws login --profile ecommerce-dev
.\.venv\Scripts\python.exe run_all.py
```

Later commands:

```
.\.venv\Scripts\python.exe scripts\run_workflow.py
.\.venv\Scripts\python.exe scripts\validate.py
.\.venv\Scripts\python.exe scripts\athena_query.py
.\.venv\Scripts\python.exe scripts\athena_query.py 03 05
```

---

## Option 3: Mac (Terminal)

Install once, with [Homebrew](https://brew.sh): `brew install python@3.11 awscli`

Unzip the project, open the folder in VS Code, open a terminal, and run:

```
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
aws login --profile ecommerce-dev
.venv/bin/python run_all.py
```

Later commands:

```
.venv/bin/python scripts/run_workflow.py
.venv/bin/python scripts/validate.py
.venv/bin/python scripts/athena_query.py
.venv/bin/python scripts/athena_query.py 03 05
```

`aws login` opens the browser to sign in and stores no permanent keys. It needs AWS CLI 2.32 or later
(`aws --version`). If it asks for a region, enter the one you want to use.

---

## Change the region

Edit `region` in `config/project_config.yaml`, for example `ap-southeast-2`. In CloudShell the region you chose in the
console is used automatically.

## Use the full dataset (optional, 500,000 orders)

Use a fresh account or bucket, because the sample uses the same order numbers for different orders.

```
python -m pip install numpy==2.1.3 pandas==2.2.3 Faker==33.1.0
python scripts/generate_ecommerce_data.py --out data/ecommerce_lake
```

Then set `source_dir: data/ecommerce_lake/raw` in the config and run `run_all.py`. Generating takes about 10 minutes.

## Problems

| Message | What to do |
|---|---|
| `explicit deny in a service control policy` | Your organization blocks that region or service. Choose an allowed region |
| `AccessDenied` on cloudformation or iam | Sign in as an administrator of the account |
| `The config profile (ecommerce-dev) could not be found` | Run `aws login --profile ecommerce-dev` |
| `Unable to locate credentials` in CloudShell | Run `export AWS_PROFILE=` and try again |
| Stack is `ROLLBACK_COMPLETE` | Delete `ecommerce-etl-bootstrap` in the CloudFormation console, then run again |
| Glue cannot assume the role | In `infrastructure/bootstrap.yaml` set `RestrictGlueTrust` default to `"false"`, delete the stack, run again |

## Stop all costs

Nothing runs on its own, because the schedule is off. To remove the project, in the console:
empty and delete the S3 bucket, delete the two Glue jobs, the workflow and the database, delete the Athena workgroup,
and delete the `ecommerce-etl-bootstrap` stack in CloudFormation. Deleting the bucket permanently deletes the data.
