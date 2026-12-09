# Notifications

Getting care alerts (falls, residents leaving bed, breathing changes) onto care staff's phones quickly and exactly once.

## Language

### Inbound

**Event**:
Something that happened that a **Recipient** must be told about, identified by its `event_id`. Submitting the same `event_id` again is the same **Event**, not a new one.
_Avoid_: Notification, message, alert (as a noun for the inbound request)

**Recipient**:
The user an **Event** is addressed to. A **Recipient** is reached through their **Devices**.
_Avoid_: User (when talking about delivery), target

**Priority**:
How urgent an **Event** is: `high` (e.g. a fall) or `normal`. A `high` **Event** goes before `normal` ones, both across **Recipients** and within one **Recipient**'s own **Events**.
_Avoid_: Severity, urgency level

### Delivery

**Device**:
One push-capable endpoint belonging to a **Recipient**, identified by its token. A **Recipient** has zero or more **Devices**.
_Avoid_: Token (when you mean the device itself), endpoint, subscription

**Delivery**:
The obligation to get one **Event** to one **Device**. An **Event** fans out into one **Delivery** for each of the **Recipient**'s **Devices** at the moment the **Event** is accepted. A **Device** registered later does not receive earlier **Events**.
_Avoid_: Push, send, notification

**Attempt**:
One try at handing a **Delivery** to the push provider. A **Delivery** may take several **Attempts**, but at most one is in flight at a time.
_Avoid_: Try, send, retry (as a noun)

**Delivered**:
The state of a **Delivery** once the push provider has accepted it, either through an **Attempt**'s success response or the provider's delivery confirmation, whichever comes first. A **Delivered** **Delivery** is never attempted again.
_Avoid_: Sent, acknowledged, complete

**Late**:
A **Delivery** that is not yet **Delivered** five seconds after its **Event** was accepted. Being **Late** is reported. It never causes the **Delivery** to be abandoned.
_Avoid_: Timed out, failed, overdue

**Recipient order**:
The order in which a **Recipient**'s **Events** were accepted. Each **Device** of that **Recipient** receives the **Events** of one **Priority** in this order; a `high` **Event** may overtake earlier `normal` ones. A later **Event**'s **Delivery** to a **Device** waits only for earlier **Deliveries** of the same **Priority** to that same **Device**.
_Avoid_: FIFO, sequence

**Expired device**:
A **Device** the push provider has permanently rejected. It is removed, and its pending **Deliveries** end without being delivered. The **Event** still reaches the **Recipient**'s other **Devices**.
_Avoid_: Dead token, invalid token

**Cancelled**:
The end state of a **Delivery** whose **Device** was removed or moved to another **Recipient** before it was **Delivered**. Distinct from a **Delivery** ended by an **Expired device**.
_Avoid_: Aborted, dropped, skipped

**Failed**:
The end state of a **Delivery** the push provider rejected permanently, because that particular push can never succeed (for example, it is too large). Later **Deliveries** to the same **Device** go ahead. Distinct from a provider refusing all pushes, which is retried until fixed.
_Avoid_: Dropped, dead, errored

**Auto-provisioned device**:
A stand-in **Device** created for a **Recipient** who has none, so that load tests have something to deliver to. A **Recipient** gets either one, or a stable number between one and three. Not a real phone.
_Avoid_: Fake device, default token
