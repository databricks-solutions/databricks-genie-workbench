"""The Genie One Eval Chat face's backend: its agent, prompt and sessions, on the shared
agent runtime. It calls the eval core only through the public names Chat's ``calls_into`` lists
; it holds no store, resolver, run starter, judge or reader of its own."""
