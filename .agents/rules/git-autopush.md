---
trigger: always_on
description: "Push each completed backend ticket to GitHub after verification."
---
# GitHub ticket delivery

For Q00–Q07 and T21–T68 follow the [roadmap delivery procedure](../../specs/BACKEND_ROADMAP.md#github-delivery). Automatically ship one verified ticket to origin/main with `./scripts/ship_ticket.sh <ID> "summary"` after staging only the reviewed ticket changes. Require remote SHA confirmation. Honor explicit local-only requests.

Never ship previews, planning work, failed gates, unrelated changes or historical tickets automatically. Do not force-push, bypass hooks or rebase automatically.
