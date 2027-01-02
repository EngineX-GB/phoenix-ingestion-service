class UserNode:

    def __init__(self, user_id, nodeType, bb):
        self.user_id = user_id
        self.nodeType = nodeType
        self.bb = bb

    def __str__(self):
        return f"UserNode(user_id={self.user_id}, nodeType='{self.nodeType}', bb={self.bb})"
