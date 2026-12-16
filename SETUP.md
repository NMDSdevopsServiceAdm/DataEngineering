# Local Environment Setup

## Prerequisites
| Tool | Windows | Mac/Linux |
|------|---------|-----------|
| Git | https://github.com/git-guides/install-git | https://github.com/git-guides/install-git |
| uv | https://docs.astral.sh/uv/getting-started/installation/ | https://docs.astral.sh/uv/getting-started/installation/ |

<i>Note: you do not need to install Python separately. `uv sync` downloads Python 3.15 and builds `.venv` with it.</i>

## Project setup (Mac/Linux)
This is currently untested as we have no Mac/Linux users on the team.
```
git clone https://github.com/NMDSdevopsServiceAdm/DataEngineering.git
cd DataEngineering
curl -LsSf https://astral.sh/uv/install.sh | sh
uv sync
```


For detailed Windows setup, see [WindowsSetup.md](https://github.com/NMDSdevopsServiceAdm/DataEngineering/blob/main/WindowsSetup.md)
