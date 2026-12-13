# Deferred revisit

1. Write a short startup document inside the workspace: goal, known state,
   artifacts, constraints, and what would count as done.
2. In the active task shell, run
   azimuth-revisit schedule --in 48h --title "Check the result" --doc notes.md
   (add --dry-run to preview, or use --goal to generate a document).
3. At expiry the new work thread reads the captured document, checks the actual outcome,
   and uses azimuth-revisit show ID --with-doc to inspect the record.
4. Record the outcome with azimuth-revisit done ID --summary "...", or use
   azimuth-revisit defer ID --in 24h --reason "..." for another bounded round.
   If max_rounds_reached, stop and ask a human to decide the next step.
