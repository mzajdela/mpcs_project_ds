
Folder summaries: (still up for discussion lol but j what i'm thinking so far)

API: takes tasks from user
    main.py will handle api tasks like register, execute, etc.
    functions.py 

Dispatcher: takes tasks and sends them to workers.
    Push, Pull, Local.py follow execution requirements from assignment
    Dispatcher.py selects which of the above is suitable to use

Workers: run functions
    files tbd

Common: common/shared functions that will be referenced by multiple objectives
    data_formatting.py defines how we will store redis data in system
    encode.py serializes/deserializes data for redis
    redis_support.py stores and recieves the data in/from redis

Tests: tests
    files tbd

Add some super basic testing (not with pytest yet just to verify function behavior)




to test dispatch code:
(not all pass rn because of the worker stuffthat still needs to be done)

run all dispatch tests:
pytest -k dispatch -v

just run pull or push:
pytest -k pull -v
pytest -k push -v


