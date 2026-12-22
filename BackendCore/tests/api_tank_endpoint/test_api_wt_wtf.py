import pytest

#endpoint and test for that
#"/create":                             test_create_water_tank
#"/get/{tank_tag}""                     test_get_specific_tank
#"/showalltanks":                       test_showalltanks
#"/showallfeatures"                     test_showallfeatures
#"/{tank_tag}/getallfeatures":          test_check_if_features_for_tank_were_created, 
#"/{tank_tag}/switchoffswitchon":       test_check_switchoffswitchon_watertank
#"/{tank_tag}/switch/{feature_name}"    test_check_switchoffswitchon_feature_name  
#"/{tank_tag}/check/{feature_name}"     test_check_check_feature_name

@pytest.mark.asyncio
async def test_create_water_tank(asgi_fast_api_client):
    response = await asgi_fast_api_client.post("/tank/create",
                           headers={"X-API-Key": "test-api-key"},
                           json={
                                "tank_tag":"tank_tag_003",
                                "name": "tank_003",
                                "capacity": 230,
                                  "owner": "owner"
                                }
                            )
    assert response.status_code == 200
    assert response.json()["tank_tag"] ==   'tank_tag_003'
    assert response.json()["name"] ==       'tank_003'
    assert response.json()["capacity"] ==    230
    assert response.json()["owner"] ==      'owner'

@pytest.mark.asyncio    
async def test_get_specific_tank(asgi_fast_api_client,add_dummy_wt_to_db):  
    tank_tag = 'test_tank_fixtures'
    response =await asgi_fast_api_client.get(f"/tank/get/{tank_tag}")
    assert response.status_code ==200
    assert response.json()["tank_tag"] ==    'test_tank_fixtures'
    assert response.json()["name"] ==        'my_test_tank'
    assert response.json()["capacity"] ==    10
    assert response.json()["owner"] ==       'admin'

@pytest.mark.asyncio    
async def test_showalltanks(asgi_fast_api_client,add_dummy_wt_to_db):    
    response =await asgi_fast_api_client.get("/tank/showalltanks")
    assert response.status_code ==200
    assert response.json()[0]["tank_tag"] ==   'test_tank_fixtures'
    assert response.json()[0]["name"] ==   'my_test_tank'
    assert response.json()[0]["capacity"] ==   10
    assert response.json()[0]["owner"] ==   'admin'    
    assert response.json()[1]["tank_tag"] ==   'test_tank_fixtures_2nd'
    assert response.json()[1]["name"] ==   'my_test_tank_2nd'
    assert response.json()[1]["capacity"] ==   2234
    assert response.json()[1]["owner"] ==   'admin'

@pytest.mark.asyncio    
async def test_showallfeatures(asgi_fast_api_client,add_dummy_wtf_to_db):    
    response =await asgi_fast_api_client.get("/tank/showallfeatures")
    assert response.status_code ==200
    assert response.json()[0]["tank_tag"] ==            'test_tank_fixtures'
    assert response.json()[0]["autofill_service"] ==    1
    assert response.json()[0]["sms_service"] ==         1
    assert response.json()[0]["email_service"] ==       1
    assert response.json()[0]["logger_service"] ==      1   
    assert response.json()[0]["water_tank_power"] ==    1    
    assert response.json()[0]["valve_status"] ==        1    
    assert response.json()[0]["details_sms_service_contact"] ==     'yes1'    
    assert response.json()[0]["details_email_service_contact"] ==   'yes1' 
    assert response.json()[1]["tank_tag"] ==            'test_tank_fixtures_2nd'
    assert response.json()[1]["autofill_service"] ==    1
    assert response.json()[1]["sms_service"] ==         1
    assert response.json()[1]["email_service"] ==       1
    assert response.json()[1]["logger_service"] ==      1   
    assert response.json()[1]["water_tank_power"] ==    0    
    assert response.json()[1]["valve_status"] ==        0    
    assert response.json()[1]["details_sms_service_contact"] ==    'yes2'    
    assert response.json()[1]["details_email_service_contact"] ==  'yes2' 

@pytest.mark.asyncio   
async def test_check_if_features_for_tank_were_created(asgi_fast_api_client):
    response = await asgi_fast_api_client.post("/tank/create",
                           headers={},
                           json={
                                "tank_tag":"tank_004",
                                "name": "name_004",
                                "capacity": 230,
                                "owner": "owner"
                                }
                            )
    assert response.status_code == 200
    result = await asgi_fast_api_client.get(f"/tank/{"tank_004"}/getallfeatures")
    assert result.status_code ==200    
    result_data=result.json()
    assert result_data["tank_tag"] ==  "tank_004"
    assert result_data["autofill_service"] ==    0
    assert result_data["sms_service"] ==         0
    assert result_data["email_service"] ==       0
    assert result_data["logger_service"] ==      0   
    assert result_data["water_tank_power"] ==    0    
    assert result_data["valve_status"] ==        0    
    assert result_data["details_sms_service_contact"] ==   None   
    assert result_data["details_email_service_contact"] == None

# @pytest.mark.asyncio   
# async def test_check_switchoffswitchon_for_tank(asgi_fast_api_client):
#     response = await asgi_fast_api_client.post("/tank/create",
#                             headers={},
#                             json={
#                                 "tank_tag": "tank_005",
#                                 "name": "name_005",
#                                 "capacity": 230,
#                                 "owner": "owner"
#                                 }
#                             )
#     assert response.status_code == 200
#     new_water_id = response.json()['tank_tag']
#     response_get =await asgi_fast_api_client.get(f"/tank/{new_water_id}/check_status")
#     assert response_get.status_code == 200    
#     response_get.json()['status'] = 1
#     response_get =await asgi_fast_api_client.get(f"/tank/{new_water_id}/check_status")
#     assert response_get.status_code == 200    
#     response_get.json()['status'] = 0
 
@pytest.mark.asyncio
async def test_check_switchoffswitchon_watertank(asgi_fast_api_client):
    tank_tag ='005'
    response = await asgi_fast_api_client.post("/tank/create",
                        headers={},
                        json={
                            "tank_tag":f'tank_{tank_tag}',
                            "name": f"name_{tank_tag}",
                            "capacity": 2301,
                            "owner": "bob"
                            }
                        )
    assert response.status_code == 200

    response2 = await asgi_fast_api_client.post(f"/tank/tank_{tank_tag}/switchoffswitchon")
    assert response2.status_code == 200

    result = await asgi_fast_api_client.get(f"/tank/tank_{tank_tag}/getallfeatures")
    assert result.status_code ==200    
    result_data=result.json()
    assert result_data["tank_tag"] ==  f'tank_{tank_tag}'
    assert result_data["water_tank_power"] ==    1    

    response2 = await asgi_fast_api_client.post(f"/tank/tank_{tank_tag}/switchoffswitchon")
    assert response2.status_code == 200
    
    result = await asgi_fast_api_client.get(f"/tank/tank_{tank_tag}/getallfeatures")
    assert result.status_code ==200    
    result_data=result.json()
    assert result_data["tank_tag"] ==  f'tank_{tank_tag}'
    assert result_data["water_tank_power"] ==    0   

@pytest.mark.asyncio
async def test_check_switchoffswitchon_feature_name(asgi_fast_api_client):
    tank_tag ='006'
    feat_name = 'valve_status'
    response = await asgi_fast_api_client.post("/tank/create",
                            headers={},
                            json={
                                "tank_tag":f'tank_{tank_tag}',
                                "name": f"name_{tank_tag}",
                                "capacity": 2301,
                                "owner": "bob"
                                }
                            )
    assert response.status_code == 200

    response2 = await asgi_fast_api_client.post(f"/tank/tank_{tank_tag}/switch/{feat_name}")
    assert response2.status_code == 200

    result = await asgi_fast_api_client.get(f"/tank/tank_{tank_tag}/getallfeatures")
    assert result.status_code ==200    
    result_data=result.json()
    assert result_data["tank_tag"] ==  f'tank_{tank_tag}'
    assert result_data[feat_name] ==    1    

    response2 = await asgi_fast_api_client.post(f"/tank/tank_{tank_tag}/switch/{feat_name}")
    assert response2.status_code == 200
    
    result = await asgi_fast_api_client.get(f"/tank/tank_{tank_tag}/getallfeatures")
    assert result.status_code ==200    
    result_data=result.json()
    assert result_data["tank_tag"] ==  f"tank_{tank_tag}"
    assert result_data[feat_name] ==    0 

@pytest.mark.asyncio
async def test_check_check_feature_name(asgi_fast_api_client):
    tank_tag ='007'
    feat_name = 'valve_status'
    response = await asgi_fast_api_client.post("/tank/create",
                            headers={},
                            json={
                                "tank_tag":f'tank_{tank_tag}',
                                "name": f"name_{tank_tag}",
                                "capacity": 2301,
                                "owner": "bob"
                                }
                            )
    assert response.status_code == 200
    response_feature = await asgi_fast_api_client.get(f"/tank/tank_{tank_tag}/check/{feat_name}")
    assert response_feature.status_code ==200 