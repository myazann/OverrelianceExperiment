# The Decision to Verify: How Trust Shapes Verification Behavior and Reliance on Conversational Agents

Code for an online experiment on overreliance and verification behavior with a conversational search agent.

Participants answered six trivia questions in a Qualtrics survey. Each question opened with a pre-written answer from the agent. That answer was either correct or incorrect. The agent was either warm (emojis, first person, friendly tone) or neutral. Participants could ask the agent follow-up questions and browse the web before giving their own answer.

## Contents

| File | Purpose |
|---|---|
| `app.py` | Gradio chat app. Follow-up messages go to GPT-4.1 with web search (OpenAI Responses API). |
| `chat_helpers.py` | Builds the starting conversation: system prompt, question, and the pre-written correct or incorrect answer. |
| `logger.py` | Saves each participant's chat to `user_data/<pid>.jsonl`. |
| `SYS_PROMPT.txt`, `SYS_PROMPT_ANT.txt` | System prompts for the neutral and the warm agent. |
| `QUESTIONS.txt` | The six questions. |
| `QualtricsTracker/` | Chrome extension and Flask collector that log the URLs participants visited during the survey. |
| `LMM.R` | Data processing, mixed-effects models, and power simulations. |

## Chat app

```bash
pip install gradio openai tiktoken
export OPENAI_API_KEY=...
python app.py
```

The survey embedded the app and set the condition through URL parameters:

- `pid`: participant ID (Qualtrics ResponseID)
- `q`: question, `Q1` to `Q6` (`Q0` is a practice item)
- `ant`: `1` for the warm agent, `0` for the neutral agent
- `cor`: `1` for a correct first answer, `0` for an incorrect one

Example: `http://localhost:7860/?pid=test&q=Q2&ant=1&cor=0`

## Tracking extension

1. Start the collector from the repository root: `pip install flask flask-cors`, then `python QualtricsTracker/collector.py`. It listens on port 8080 and writes `QualtricsTracker/logs/<ResponseID>.csv`.
2. Set `COLLECTOR_URL` in `QualtricsTracker/background.js` to the collector's public address. The study used an ngrok tunnel.
3. In Chrome, open `chrome://extensions`, turn on Developer mode, and load `QualtricsTracker/` as an unpacked extension.

`QualtricsTracker/PrivacyPolicy.md` lists the data the extension collects.

## Analysis

`LMM.R` reads the study data from the folder above the repository: `../SurveyResults.csv`, `../Prolific.csv`, `../ExtensionLogs/`, and `../Conversations/`. The data is not included here.

R packages: tidyverse, jsonlite, lubridate, lme4, lmerTest, mixedpower, simr.
