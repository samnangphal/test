import auth

auth.save_users({
    "admin": {"role": "admin", "hash": auth.hash_pw("admin168"),
              "status": "active", "default_pw": True}
})
print("Done. Only one user now: admin  (password: admin168)")
print("Now run:  py -3.12 server.py")
