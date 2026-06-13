# ICU Deterioration Detection Agent

A single-file Python application that uses Anthropic Claude in streaming mode to detect real-time ICU patient deterioration based on live vital sign data.

This is the core agent component extracted from the larger [Sepsis Watchtower](https://github.com/leela56/sepsis-risk-dashboard) project.

## What It Does

- Reads streaming ICU patient vitals
- - Applies Sepsis-3 clinical deterioration criteria
  - - Uses Anthropic Claude with streaming to generate real-time risk assessments
    - - Outputs structured JSON responses with risk level and clinical reasoning
     
      - ## Stack
     
      - - Python
        - - Anthropic Claude API (streaming mode)
          - - MIMIC-IV ICU data
           
            - ## Setup
           
            - ```bash
              pip install anthropic python-dotenv
              # Add ANTHROPIC_API_KEY to .env
              python icu_deterioration_detection_agentic_streaming.py
              ```

              ---

              *For the full production version with Kafka streaming, FastAPI backend, and Next.js dashboard, see [sepsis-risk-dashboard](https://github.com/leela56/sepsis-risk-dashboard).*
