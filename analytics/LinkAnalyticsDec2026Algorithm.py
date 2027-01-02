import json
from types import SimpleNamespace

import mysql
from mysql.connector import DataError

from analytics.AnalyticsUtil import AnalyticsUtil
from model.LinksModel import LinksModel
from model.UserNode import UserNode


class LinkAnalyticsDec2026Algorithm:

    def __init__(self):
        pass

    """
    2026-11-28: Experimental code to create a basic graph with hops of 5
    
    What is this code for? If it's not used for anything, then delete it.
    """

    def get_user_2_list(self, user_id_list: list[str], starting_iteration_number, number_of_iterations, cursor):
        query1 = f"select user_id_2 from tbl_link where user_id_1 in ({AnalyticsUtil.join_strings_from_list(user_id_list)})"
        cursor.execute(query1)
        user_id_list.clear()
        resultset_userids = cursor.fetchall()
        for (user_id,) in resultset_userids:
            user_id_list.append(user_id)
        starting_iteration_number = starting_iteration_number + 1
        if starting_iteration_number < number_of_iterations:
            self.get_user_2_list(user_id_list, starting_iteration_number, number_of_iterations, cursor)
        else:
            # don't iterate and check the status of the clients to see if they have any red flags associated with them.
            red_flag_query = f"SELECT user_id from tbl_client where user_id in ({AnalyticsUtil.join_strings_from_list(user_id_list)}) and preference_list like '%" + AnalyticsUtil.lookup_data(
                "BK") + "%'"
            cursor.execute(red_flag_query)
            resultset = cursor.fetchall()
            for (bad_user,) in resultset:
                print("BK_User : " + bad_user)

    @staticmethod
    def define_node_type(relationship: str) -> str:
        if relationship == "SP_TO_P":
            return "P"
        else:
            return "SP"

    def get_linked_users(self, user_nodes: list[UserNode], not_user_nodes: [UserNode], relationship):
        mydb = mysql.connector.connect(
            host="localhost",
            user="root",
            password="root",
            database="dev_db_phoenix"
        )
        user_list = []
        mysql_cursor = mydb.cursor()
        user_ids = [obj.user_id for obj in user_nodes]
        not_user_ids = [obj.user_id for obj in not_user_nodes]
        user_ids_list_string = ",".join(f"'{x}'" for x in user_ids)
        not_user_id_list_string = "''" if len(not_user_ids) == 0 else ",".join(f"'{x}'" for x in not_user_ids)

        query1 = (f"SELECT l.user_id_2, JSON_CONTAINS(c.preference_list, '\"" + AnalyticsUtil.lookup_data("BK") + "\"') AS has_filming "
                  f"FROM tbl_link as l "
                  f"left join tbl_client as c on c.user_id = l.user_id_2 "
                  f"where l.user_id_1 in ({user_ids_list_string}) "
                  f""
                  f"and l.user_id_2 not in ({not_user_id_list_string}) and relationship = '{relationship}'")
        print("Query>> " + query1)
        mysql_cursor.execute(query1)
        resultset_userids = mysql_cursor.fetchall()
        for (user_id, bb) in resultset_userids:
            _bb = None if bb is None else bool(bb)
            recordObj = SimpleNamespace(userId=user_id, bb=_bb)
            user_list.append(recordObj)
        mysql_cursor.close()
        mydb.close()
        print(f"PASS | Input: {len(user_ids)} with output: {len(resultset_userids)} records")

        user_node_list = []
        for user in user_list:
            # determine the node type as follows:
            # if the relationship is SP_TO_P, then nodeType = 'P'
            # if the relationship is P_TO_SP, then nodeType = 'SP'
            user_node_list.append(UserNode(user.userId, LinkAnalyticsDec2026Algorithm.define_node_type(relationship), user.bb))

        return user_node_list



    def adjustRelationship(self, relationship: str) -> str:
        if relationship == "SP_TO_P":
            return "P_TO_SP"
        else:
            return "SP_TO_P"

    def _has_bb(self, list_of_nodes: [UserNode]) -> bool:
        _bb = False
        for u in list_of_nodes:
            if u.bb is not None and u.bb == True:
                _bb = True
        return _bb


    """
        root_node = sp1

        sp1 | [p] : find_nodes(sp -> p)
        for each of p in [p] | find_nodes(p -> sp, not including sp1)
            for each of sp in [sp] | find_notes (sp -> p, not including [p]
    """

    """
        Network Graph Algorithm to identify the links between users and find out
        which users are marked as 'malformed'.
    """

    def fetch_links(self, nodes, relationship, exclude_nodes, max_depth_level, depth_level, total_list_of_nodes,
                    total_list_of_edges, bb_level_set):
        for node in nodes:
            if depth_level >= max_depth_level:
                continue
            list_of_nodes = c.get_linked_users([node], exclude_nodes, relationship)

            # check if the BB flag applied:
            _bb = self._has_bb(list_of_nodes)
            if _bb:
                bb_level_set.add(depth_level)

            # add the list of nodes to the total list of nodes (total list of sp and p)
            total_list_of_nodes.extend(list_of_nodes)
            # get the edges
            for l in list_of_nodes:
                if relationship == "SP_TO_P":
                    if (node.user_id, l.user_id) in total_list_of_edges:
                        total_list_of_edges[(node.user_id, l.user_id)] += 1
                    else:
                        total_list_of_edges[(node.user_id, l.user_id)] = 1
                if relationship == "P_TO_SP":
                    if (l.user_id, node.user_id) in total_list_of_edges:
                        total_list_of_edges[(l.user_id, node.user_id)] += 1
                    else:
                        total_list_of_edges[(l.user_id, node.user_id)] = 1

            if len(list_of_nodes) == 0:
                continue
            exclude_nodes.append(node)
            # if relationship == "SP_TO_P":
            #    relationship = "P_TO_SP"
            # else:
            #    relationship = "SP_TO_P"
            depth_level = depth_level + 1
            self.fetch_links(list_of_nodes, self.adjustRelationship(relationship), exclude_nodes, max_depth_level, depth_level,
                        total_list_of_nodes, total_list_of_edges, bb_level_set)
            depth_level = depth_level - 1  # added this line after the recursive function (at the end of a given
            # iteration is complete


    def run(self, user_id, bb, max_depth_level):

        # userId 9480527 - is a simple example
        # userId 9496705 - another simple example
        # userId 9359337 - the one used to test the algorithm
        # 9480237

        # 9007418

        # 9528260 - 01/01/27

        startingUserNode = UserNode(user_id, "SP", bb)  # the third parameter should be injected
        starting_node = [startingUserNode]
        _max_depth_level = max_depth_level  # this should be customisable - determines the number of levels to go into the graph
        total_list_of_nodes = []
        total_list_of_edges = {}  # key = tuple (sp_userid, p_userid) -> integer (the weight)
        bb_level_set = set()
        # add the root node here:
        total_list_of_nodes.append(startingUserNode)

        c.fetch_links(starting_node, "SP_TO_P", [], _max_depth_level, 1, total_list_of_nodes,
                      total_list_of_edges, bb_level_set)

        links_model = LinksModel(startingUserNode, _max_depth_level, total_list_of_nodes, total_list_of_edges,
                                 bb_level_set)
        return json.dumps(links_model.to_dict(), indent=4)

if __name__ == "__main__":
    c = LinkAnalyticsDec2026Algorithm()
    jsonString = c.run("800128", False, 3)
    print(jsonString)

