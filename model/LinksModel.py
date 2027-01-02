from model.UserNode import UserNode


class LinksModel:

    def __init__(self, starting_node: UserNode, max_depth_level, total_list_of_nodes, total_list_of_edges, bb_level_list):
        self.starting_node = starting_node
        self.max_depth_level = max_depth_level
        self.total_list_nodes = total_list_of_nodes
        self.total_list_of_edges = total_list_of_edges
        self.bb_level_list = bb_level_list

    def to_dict(self):

        return {
            "starting_node": {
                "user_id": self.starting_node.user_id,
                "nodeType": self.starting_node.nodeType,
                "bb": self.starting_node.bb
            },

            "max_depth_level": self.max_depth_level,

            "total_list_nodes": [
                {
                    "user_id": node.user_id,
                    "nodeType": node.nodeType,
                    "bb": node.bb
                }
                for node in self.total_list_nodes
            ],

            "total_list_of_edges": [
                {
                    "source": key[0],
                    "target": key[1],
                    "value": value
                }
                for key, value in self.total_list_of_edges.items()
            ],

            "bb_level_list": list(self.bb_level_list)
        }
