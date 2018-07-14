# Single Node Write Lock Procedure
This page describes the procedure to lock and unlock a lockpoint by a read lock using a single Redis server. This procedure also take `is_fair` flag in consideration to enforce and not enforce the fairness policy.

## Parameters
`is_fair` : true indicates that fair policy is enforced, false otherwise

`lockpoint` : string of lockpoint name on Redis server

`lease_time` : positive integer of lease time on the lock

`client_id` : unique id of client

`lock_id` : unique id of lock

`first_attempt` : boolean true if this is first locking attempt, false otherwise

## Locking Process
````python
if((not first_attempt) and is_fair):
  wait_len = llen("lockwait." + lockpoint)
  if(wait_len != 0):
    rpush("lockwait." + lockpoint, (client_id + "." + lock_id))
    expire("lockwait." + lockpoint, lease_time) # Set lockwait lease time 
    subscribe("lockchannel." + lockpoint) # Subscribe to lock - see Waiting Process for listener function
    return false # consider locking to be unsuccessful

# Attempt to lock
if(setnx("lockpoint." + lockpoint, (client_id + "." + lock_id)) == 1): # lock success
  expire("lockpoint." + lockpoint, lease_time) # Set lock lease time 
  return true # consider locking to be success

else: # lock failed
  if(is_fair) 
    rpush("lockwait." + lockpoint, (client_id + "." + lock_id)) # Only fair gets to wait in the list
    expire("lockwait." + lockpoint, lease_time) # Set lockwait lease time 
  subscribe("lockchannel." + lockpoint) # Subscribe to lock - see Waiting Process for listener function
  return false # consider locking to be unsuccessful
````

## Waiting Process
````python
if(is_fair): # fair
  while:
    element = get("lockwait." + lockpoint) # Retrieves first lock from lockwait
    if(client_id != getClientIdFromString(element)) # If this first lock does not live in this client, ignore
      break
    lpop("lockwait." + lockpoint) # pop off the list
    lock = retrieveLockFromString(element) # Get lock from lock_id
    if(lock == null): # Lock may be timed out
      continue
    lock.lock(true) # Attempt to lock
else: # unfair
  lock = getRandomLock() # Unspecified behavior on ordering of locks - can be random
  lock.lock(true) # Attempt to lock
````

## Unlocking Process
````python
del("lockpoint." + lockpoint) # Delete the lockpoint
publish("lockchannel." + lockpoint, ".") # Notify other waiting lockpoints
````