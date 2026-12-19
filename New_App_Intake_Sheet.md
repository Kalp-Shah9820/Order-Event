# New App Intake Sheet — building a chat assistant for [App Name]

**Purpose:** We're building an assistant that lets someone control **[App Name]**
by typing plain-English requests (the same way our ETABS assistant works). To
build it, we need to understand two things: (A) how the app can be driven by
code, and (B) what tasks people actually want to do in it.

**How to use this sheet:** Send **Part A** to whoever knows the app's automation
/ API side (an in-house developer, an IT contact, or the software vendor's
support). Send **Part B** to a day-to-day expert user of the app. They don't
need to be the same person.

**One ground rule for everyone:** if you're not sure of an answer, please say
"not sure" rather than guessing — a wrong assumption here causes wrong results
later.

---

## Part A — How the app can be driven (for a developer / IT / the vendor)

1. **Does [App Name] have an automation API?** What kind is it — a COM/ActiveX
   interface, a Python or .NET SDK, a REST/web API, or a command-line
   interface? (If you're not sure: does it support scripting, macros, or
   plugins at all?)

2. **Where do I get the API documentation?** A help file, an online reference,
   an SDK download, or a sample project — anything that lists the available
   commands and how to call them.

3. **How does a program connect to it?** Does it attach to an already-running
   copy of the app, launch a new one, or connect to a server address? If you
   have a tiny working example ("hello world") script, please share it.

4. **What login or license is needed to use the API?** A per-user seat? An API
   key or token? Is API usage metered or rate-limited (i.e. does it cost money
   per call)?

5. **Where does it run?** On each user's own PC, or in the cloud? Which
   operating system (Windows / Mac / web)?

6. **How many files or sessions can be open at once?** Is there a limit on
   simultaneous use (e.g. one document per instance, or a fixed number of
   seats)?

7. **How does the API report errors?** Exceptions, numeric error codes, status
   messages in a response, or something else?

8. **Are there units, coordinate systems, or defaults I must set explicitly?**
   Any place where a wrong assumption would silently produce a wrong-but-
   plausible result?

9. **Are there official example scripts or a user community** (e.g. a GitHub
   search that returns working samples) I can learn from?

---

## Part B — What tasks to build (for an expert user of the app)

1. **List the 5–10 things you do most often in [App Name]** that you'd love to
   do just by typing a request. Plain words are fine (e.g. "create a floor
   plan", "run the report", "export to PDF").

2. **For each task, what information do you have to provide, and in what
   units?** (e.g. "a room needs a width and height in metres.")

3. **For each task, how do you know it worked?** What result, number, or output
   confirms success?

4. **Which tasks are risky or destructive** (overwrite a file, delete things,
   discard results) and should ask for a confirmation before doing them?

5. **What should be OUT of scope for the first version?** What should the
   assistant politely refuse rather than attempt?

6. **Do you have example files** — a "before" and a known-correct "after", with
   the expected results — that we can test the assistant against?

7. **What terms or jargon should we know?** A short glossary of words you use
   daily that an outsider wouldn't understand.

---

## Example of good answers (filled in for ETABS, so people see the level of detail)

**Part A, Q1:** "Yes — a COM API called the CSI OAPI, Windows only."
**Part A, Q2:** "Help file `CSI API ETABS v1.chm` in the install folder."
**Part A, Q3:** "Attach to a running instance via the ProgID
`CSI.ETABS.API.ETABSObject`, or launch one."
**Part A, Q7:** "Every call returns 0 for success, non-zero for failure — it
does not throw."
**Part A, Q8:** "Units must be set once at connection (we use kip-ft); a
mismatch gives plausible but wrong numbers."

**Part B, Q1:** "Create a grid and stories; assign steel sections; apply loads;
run the analysis; get storey drifts; run the AISC 360 design check."
**Part B, Q3:** "Storey drifts come back as a table; the total base reaction
should match the expected building weight — that's the sanity check."
**Part B, Q4:** "Deleting members and overwriting the model — confirm first."
**Part B, Q5:** "Concrete design, connection design, composite members — refuse
these in version 1."

---

*Once we have Part A and Part B answered, building the assistant is the same
recipe every time: a thin connection wrapper, one tool per task, registered so
Claude can call them.*
