# Jupyter Notebooks on Amazon Web Services Amazon SageMaker AI

## Steps to Launch
1. Go to [Amazon SageMaker AI - Notebooks](https://eu-west-2.console.aws.amazon.com/sagemaker/home?region=eu-west-2#/notebooks-and-git-repos)
2. Start the notebook you require (or `Create notebook instance`)
3. The Notebook should automatically open in a new window
4. Stopping the instance when finished is good practice; it also stops itself after an hour idle

## Cost awareness
- Amazon SageMaker pricing is based on pay-as-you-go costs for resources, metadata storage, and API requests
- Stop the notebook after use (it auto-stops after an hour idle)

## Notebooks
Notebooks are ad-hoc and are not committed to this repo; they live on the instance. Claude writes new ones locally to the gitignored `notebooks/<ticket>/` and you upload them; see `.claude/skills/sagemaker/SKILL.md`. To repeat earlier work, download the existing notebook from SageMaker into that folder and ask Claude to personalise it.

Shared notebooks worth reusing are in `~/SageMaker/shared/` on the instance.

To compare rolling average variants for a categorical (employment status, gender and so on), use the experiment folder on the instance (`~/SageMaker/Categorical/rolling_average/`, README there; not in this repo).


# Jupyter Notebooks on Amazon Web Services Elastic MapReduce (EMR)

## Steps to Launch
1. Go to [Amazon Web Services EMR Console](https://eu-west-2.console.aws.amazon.com/elasticmapreduce/home?region=eu-west-2)
2. Clone the most recent terminated cluster
3. Wait for cluster to build (5–10 mins)
4. Go to "Workspaces (Notebooks)"
5. Select the notebook you require (or create a new notebook) and Attach cluster
6. The Notebook should automatically load, but select "Quick launch" if not
7. Terminate the cluster when finished

## EMR Python Libraries
We use a bootstrap script to install extra libraries.

Edit it locally:
```bash
aws s3 cp s3://aws-emr-resources-.../install-python-libraries-for-emr.sh .
# Edit the file
aws s3 cp ./install-python-libraries-for-emr.sh s3://aws-emr-resources-.../
```

## Cost awareness
- EMR clusters are billed per instance minute
- Always terminate the cluster after use

## Troubleshooting
- Ensure cluster is active before starting notebooks
- Restart kernel if new libraries aren’t found
